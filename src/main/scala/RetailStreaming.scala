import java.nio.file.Files

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, concat, from_json, json_array_length, length, lit, nullif, trim, try_to_timestamp, upper}
import org.apache.spark.sql.functions.{approx_count_distinct, count, sum, window}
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
    StructField("Country", StringType, nullable = true)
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
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "retail-transactions")
        .option("startingOffsets", "earliest")
        .load()
        .selectExpr("CAST(value AS STRING) AS json")

      val transactions = parseTransactions(jsonMessages)
      val cleanSales = cleanTransactions(transactions)
      val hourlySales = aggregateHourlySales(withEventTime(cleanSales))
      hourlySales.printSchema()

      // Replay from the earliest offsets with a fresh checkpoint for this test.
      val checkpoint = Files.createTempDirectory("retail-kafka-window-aggregation-")
      val query = hourlySales.writeStream
        .format("console")
        .outputMode("append")
        .option("numRows", "100")
        .option("truncate", "false")
        .option("checkpointLocation", checkpoint.toUri.toString)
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
      .filter(
        length(col("InvoiceNo")) > 0 &&
          !upper(col("InvoiceNo")).startsWith("C") &&
          col("Quantity") > 0 &&
          col("UnitPrice") > 0 &&
          length(col("Country")) > 0 &&
          length(col("InvoiceDate")) > 0
      )
      .withColumn("TotalSales", col("Quantity") * col("UnitPrice"))
  }

  def withEventTime(cleanSales: DataFrame): DataFrame = {
    cleanSales
      .withColumn("EventTime", try_to_timestamp(col("InvoiceDate"), lit(invoiceDatePattern)).cast(TimestampType))
      .filter(col("EventTime").isNotNull)
  }

  def aggregateHourlySales(salesWithEventTime: DataFrame): DataFrame = {
    salesWithEventTime
      .withWatermark("EventTime", watermarkDelay)
      .groupBy(window(col("EventTime"), "1 hour").as("SalesHour"), col("Country"))
      .agg(
        sum(col("TotalSales")).as("HourlyTotalSales"),
        count(lit(1)).as("TransactionCount"),
        approx_count_distinct(col("CustomerID"), 0.05).as("EstimatedCustomers")
      )
      .select(
        col("SalesHour.start").as("WindowStart"),
        col("SalesHour.end").as("WindowEnd"),
        col("Country"), col("HourlyTotalSales"), col("TransactionCount"), col("EstimatedCustomers")
      )
  }
}
