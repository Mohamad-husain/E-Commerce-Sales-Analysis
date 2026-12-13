import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.DecimalType
import org.apache.spark.sql.streaming.Trigger

/**
 * Writes hourly sales per country to MongoDB for the dashboard.
 *
 * It reuses the parsing, cleaning, event-time and hourly aggregation steps from
 * RetailStreaming unchanged (the aggregation already includes the HyperLogLog++
 * estimate EstimatedCustomers), so this file only adds the MongoDB output.
 *
 * Modes:
 *   batch  [excelPath]  Reads the whole Excel file once (no Kafka). Fills MongoDB
 *                       with every hour, including the last hours of the dataset.
 *   stream              Reads the Kafka topic retail-transactions and writes each
 *                       finalized hour as soon as the watermark closes it.
 *
 * Writes are idempotent upserts keyed on (WindowStart, WindowEnd, Country),
 * matching the unique index created by mongo/init/01-indexes.js, so a retried
 * or repeated run never duplicates rows.
 */
object MongoHourlySales {
  private val MongoUri = "mongodb://localhost:27017"
  private val Database = "retail"
  private val Collection = "hourly_sales"
  private val KeyFields = "WindowStart,WindowEnd,Country"

  // MongoDB Decimal128 holds at most 34 significant digits; Spark's sum gives decimal(38,8).
  private val SalesType = DecimalType(34, 8)

  // Checkpoint for the stream mode; the team's .gitignore already excludes checkpoints/.
  private val StreamCheckpoint = "checkpoints/mongo-hourly-sales"

  def main(args: Array[String]): Unit = {
    val mode = args.headOption.getOrElse("batch")
    require(mode == "batch" || mode == "stream", s"Unknown mode '$mode'. Use 'batch' or 'stream'.")

    val spark = SparkSession.builder()
      .appName(s"Retail Hourly Sales to MongoDB ($mode)")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.mongodb.write.connection.uri", MongoUri)
      .getOrCreate()

    try {
      spark.sparkContext.setLogLevel("WARN")
      if (mode == "batch") runBatch(spark, args.lift(1).getOrElse(ExcelReader.DefaultPath))
      else runStream(spark)
    } finally {
      spark.stop()
    }
  }

  /**
   * Hourly sales per country from the team's aggregation
   * (RetailStreaming.aggregateHourlySales, which includes EstimatedCustomers),
   * with the sales total cast so it fits MongoDB Decimal128.
   */
  def hourlyForMongo(salesWithEventTime: DataFrame): DataFrame = {
    RetailStreaming.aggregateHourlySales(salesWithEventTime)
      .withColumn("HourlyTotalSales", col("HourlyTotalSales").cast(SalesType))
  }

  /** Upserts one DataFrame of hourly rows into MongoDB. */
  def writeToMongo(hourly: DataFrame): Unit = {
    hourly.write
      .format("mongodb")
      .mode("append")
      .option("database", Database)
      .option("collection", Collection)
      // Replace the document with the same key, or insert it when none exists.
      .option("operationType", "replace")
      .option("idFieldList", KeyFields)
      .option("upsertDocument", "true")
      .save()
  }

  private def runBatch(spark: SparkSession, excelPath: String): Unit = {
    val jsonPath = Files.createTempFile("mongo-hourly-sales-", ".jsonl")
    try {
      // Same approach as HLLBenchmark: stream Excel rows to JSON lines on disk,
      // so the same JSON parsing as the Kafka path is used.
      val writer = Files.newBufferedWriter(jsonPath, UTF_8)
      try {
        ExcelReader.foreachRecord(excelPath)(_ => ()) { transaction =>
          writer.write(Producer.toJson(transaction))
          writer.newLine()
        }
      } finally {
        writer.close()
      }

      val jsonMessages = spark.read.text(jsonPath.toString).toDF("json")
      val parsed = RetailStreaming.parseTransactions(jsonMessages)
      val cleanSales = RetailStreaming.cleanTransactions(parsed)
      val hourly = hourlyForMongo(RetailStreaming.withEventTime(cleanSales)).cache()

      val rows = hourly.count()
      writeToMongo(hourly)
      println(s"Upserted $rows hourly rows into $Database.$Collection")
      hourly.unpersist()
    } finally {
      Files.deleteIfExists(jsonPath)
    }
  }

  private def runStream(spark: SparkSession): Unit = {
    val jsonMessages = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", "localhost:9092")
      .option("subscribe", "retail-transactions")
      .option("startingOffsets", "earliest")
      .load()
      .selectExpr("CAST(value AS STRING) AS json")

    val parsed = RetailStreaming.parseTransactions(jsonMessages)
    val cleanSales = RetailStreaming.cleanTransactions(parsed)
    val hourly = hourlyForMongo(RetailStreaming.withEventTime(cleanSales))

    val query = hourly.writeStream
      // Upsert the current partial value each trigger so the dashboard can show
      // an hour while its transactions are still arriving.
      .outputMode("update")
      .trigger(Trigger.ProcessingTime("30 seconds"))
      .option("checkpointLocation", StreamCheckpoint)
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        // A retried micro-batch writes the same keys again; the upsert makes that safe.
        batch.persist()
        try {
          val rows = batch.count()
          if (rows > 0) {
            writeToMongo(batch)
            println(s"Batch $batchId: upserted $rows hourly rows")
          }
        } finally {
          batch.unpersist()
        }
      }
      .start()

    query.awaitTermination()
  }
}
