import java.nio.file.Files

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, from_json}
import org.apache.spark.sql.types.{DecimalType, StringType, StructField, StructType}

object RetailStreaming {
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
      .appName("Retail Kafka JSON Parsing Test")
      .master("local[2]")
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
      transactions.printSchema()

      // Replay from the earliest offsets with a fresh checkpoint for this test.
      val checkpoint = Files.createTempDirectory("retail-kafka-json-parsing-")
      val query = transactions.writeStream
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
    jsonMessages
      .select(from_json(col("json"), transactionSchema, Map("mode" -> "PERMISSIVE")).as("transaction"))
      .select("transaction.*")
  }
}
