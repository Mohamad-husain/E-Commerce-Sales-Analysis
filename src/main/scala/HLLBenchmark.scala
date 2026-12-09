import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{approx_count_distinct, col, countDistinct, window}

object HLLBenchmark {
  private val RelativeStandardDeviation = 0.05

  def main(args: Array[String]): Unit = {
    val path = args.headOption.getOrElse(ExcelReader.DefaultPath)
    val spark = SparkSession.builder()
      .appName("Hourly Customer Count Benchmark")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    try {
      spark.sparkContext.setLogLevel("WARN")
      val jsonPath = Files.createTempFile("hll-benchmark-", ".jsonl")

      try {
        // Stream Excel rows to disk to keep them off the driver heap.
        val writer = Files.newBufferedWriter(jsonPath, UTF_8)
        try {
          ExcelReader.foreachRecord(path)(_ => ()) { transaction =>
            writer.write(Producer.toJson(transaction))
            writer.newLine()
          }
        } finally {
          writer.close()
        }

        // Reuse the existing transaction parsing and cleaning steps.
        val jsonMessages = spark.read.text(jsonPath.toString).toDF("json")
        val parsed = RetailStreaming.parseTransactions(jsonMessages)
        val cleanSales = RetailStreaming.cleanTransactions(parsed)
        val salesWithEventTime = RetailStreaming.withEventTime(cleanSales)

        val exact = exactCount(salesWithEventTime)
        val approximate = approximateCount(salesWithEventTime)
        val hourlyCounts = exact
          .join(approximate, Seq("WindowStart", "WindowEnd", "Country"))
          .orderBy("WindowStart", "Country")

        hourlyCounts.show(100, truncate = false)
      } finally {
        Files.deleteIfExists(jsonPath)
      }
    } finally {
      spark.stop()
    }
  }

  def exactCount(salesWithEventTime: DataFrame): DataFrame = {
    salesWithEventTime
      .groupBy(window(col("EventTime"), "1 hour").as("SalesHour"), col("Country"))
      .agg(countDistinct(col("CustomerID")).as("ExactCustomerCount"))
      .select(
        col("SalesHour.start").as("WindowStart"),
        col("SalesHour.end").as("WindowEnd"),
        col("Country"),
        col("ExactCustomerCount")
      )
  }

  def approximateCount(salesWithEventTime: DataFrame): DataFrame = {
    salesWithEventTime
      .groupBy(window(col("EventTime"), "1 hour").as("SalesHour"), col("Country"))
      .agg(
        approx_count_distinct(col("CustomerID"), RelativeStandardDeviation).as("ApproxCustomerCount")
      )
      .select(
        col("SalesHour.start").as("WindowStart"),
        col("SalesHour.end").as("WindowEnd"),
        col("Country"),
        col("ApproxCustomerCount")
      )
  }
}
