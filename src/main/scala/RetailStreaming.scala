import java.nio.file.Files

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.functions.{col, concat, from_json, json_array_length, length, lit, nullif, trim, try_to_timestamp, upper}
import org.apache.spark.sql.functions.{abs, approx_count_distinct, count, sum, when, window}
import org.apache.spark.sql.types.{DecimalType, StringType, StructField, StructType, TimestampType}

object RetailStreaming {
  private val watermarkDelay = "10 minutes"
  private val invoiceDatePattern = "yyyy-MM-dd'T'HH:mm[:ss[.SSSSSSSSS]]"

  private val transactionSchema = StructType(Seq(
    StructField("InvoiceNo", StringType, nullable = true),
    StructField("StockCode", StringType, nullable = true),
    StructField("Description", StringType, nullable = true),
    StructField("Quantity", DecimalType(18, 4), nullable = true),
    StructField("InvoiceDate", StringType, nullable = true),
    StructField("UnitPrice", DecimalType(18, 4), nullable = true),
    StructField("CustomerID", StringType, nullable = true),
    StructField("Country", StringType, nullable = true),
    StructField("EventId", StringType, nullable = true)
  ))

  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Retail Hourly Sales")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    try {
      val jsonMessages = spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
        .option("subscribe", "retail-transactions")
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(value AS STRING) AS json")

      val transactions = parseTransactions(jsonMessages)
      val cleanSales = cleanTransactions(transactions)
      val hourlySales = aggregateHourlySales(deduplicateTransactions(withEventTime(cleanSales)))
      hourlySales.printSchema()

      // Replay from the earliest offsets with a fresh checkpoint for this test.
      val checkpoint = Files.createTempDirectory("retail-kafka-window-aggregation-")
      val query = hourlySales.writeStream
        .format("console")
        .outputMode("append")
        .option("numRows", "100")
        .option("truncate", "false")
        .option("checkpointLocation", checkpoint.toUri.toString)
        .trigger(Trigger.ProcessingTime(sys.env.getOrElse("SPARK_TRIGGER_INTERVAL", "5 seconds")))
        .start()

      query.awaitTermination()
    } finally {
      spark.stop()
    }
  }

  def parseTransactions(jsonMessages: DataFrame): DataFrame = {
    val json = col("json")
    val schemaWithCorruptRecord = transactionSchema.add("_corrupt_record", StringType)
    val jsonOptions = Map(
      "mode" -> "PERMISSIVE",
      "columnNameOfCorruptRecord" -> "_corrupt_record",
      "allowSingleQuotes" -> "false",
      "allowNonNumericNumbers" -> "false"
    )
    jsonMessages
      // Spark can parse a valid prefix. Check that the entire message is one JSON object.
      .filter(json.rlike("""^\s*\{""") &&
        json_array_length(concat(lit("["), json, lit("]"))) === 1 &&
        json_array_length(concat(lit("["), json, lit(",null]"))) === 2)
      .select(from_json(json, schemaWithCorruptRecord, jsonOptions).as("transaction"))
      .filter(col("transaction").isNotNull && col("transaction._corrupt_record").isNull)
      .select("transaction.*")
      .drop("_corrupt_record")
  }

  def cleanTransactions(transactions: DataFrame): DataFrame = {
    transactions
      .withColumn("InvoiceNo", trim(col("InvoiceNo")))
      .withColumn("Country", trim(col("Country")))
      .withColumn("InvoiceDate", trim(col("InvoiceDate")))
      .withColumn("CustomerID", nullif(trim(col("CustomerID")), lit("")))
      .withColumn("EventId", trim(col("EventId")))
      .filter(
        length(col("InvoiceNo")) > 0 &&
          length(col("EventId")) > 0 &&
          !upper(col("InvoiceNo")).startsWith("C") &&
          col("Quantity") =!= 0 &&
          col("UnitPrice") > 0 &&
          length(col("Country")) > 0 &&
          length(col("InvoiceDate")) > 0
      )
      .withColumn("TotalSales", when(col("Quantity") > 0, col("Quantity") * col("UnitPrice"))
        .otherwise(lit(0).cast(DecimalType(37, 8))))
      .withColumn("ReturnAmount", when(col("Quantity") < 0, abs(col("Quantity")) * col("UnitPrice"))
        .otherwise(lit(0).cast(DecimalType(37, 8))))
      .withColumn("ReturnCount", when(col("Quantity") < 0, lit(1L)).otherwise(lit(0L)))
  }

  def withEventTime(cleanSales: DataFrame): DataFrame = {
    cleanSales
      .withColumn("EventTime", try_to_timestamp(col("InvoiceDate"), lit(invoiceDatePattern)).cast(TimestampType))
      .filter(col("EventTime").isNotNull)
  }

  /**
   * Remove repeated source lines while their event-time state is retained.
   * EventId is the stable XLSX worksheet row identity added by ExcelReader.
   * The same event ID is also protected by the existing stream checkpoint.
   */
  def deduplicateTransactions(salesWithEventTime: DataFrame): DataFrame =
    salesWithEventTime
      .withWatermark("EventTime", watermarkDelay)
      .dropDuplicates("EventId")

  def aggregateHourlySales(salesWithEventTime: DataFrame): DataFrame = {
    salesWithEventTime
      .groupBy(window(col("EventTime"), "1 hour").as("SalesHour"), col("Country"))
      .agg(
        sum(col("TotalSales")).as("HourlyTotalSales"),
        sum(col("ReturnAmount")).as("HourlyReturnAmount"),
        sum(col("ReturnCount")).as("ReturnCount"),
        count(lit(1)).as("TransactionCount"),
        approx_count_distinct(when(col("Quantity") > 0, col("CustomerID")), 0.05).as("EstimatedCustomers")
      )
      .select(
        col("SalesHour.start").as("WindowStart"),
        col("SalesHour.end").as("WindowEnd"),
        col("Country"), col("HourlyTotalSales"), col("HourlyReturnAmount"), col("ReturnCount"),
        col("TransactionCount"), col("EstimatedCustomers")
      )
  }
}
