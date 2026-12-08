import java.nio.file.Files

import org.apache.spark.sql.SparkSession

object RetailStreaming {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Retail Kafka Connection Test")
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

      // Use a fresh checkpoint for each connection test so earliest takes effect.
      val checkpoint = Files.createTempDirectory("retail-kafka-connection-")
      val query = jsonMessages.writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("checkpointLocation", checkpoint.toUri.toString)
        .start()

      query.awaitTermination()
    } finally {
      spark.stop()
    }
  }
}
