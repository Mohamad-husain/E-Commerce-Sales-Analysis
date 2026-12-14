import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, StandardCopyOption}
import java.sql.Timestamp
import java.time.Instant

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.DecimalType

object RetailWindowAggregationTest {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Retail Hourly Window Checks")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    try {
      spark.sparkContext.setLogLevel("WARN")
      val root = Files.createTempDirectory("retail-window-aggregation-test-")
      val input = Files.createDirectory(root.resolve("input"))
      val checkpoint = root.resolve("checkpoint")
      println(s"Window test checkpoint: $checkpoint")

      val messages = spark.readStream.text(input.toUri.toString).toDF("json")
      val parsed = RetailStreaming.parseTransactions(messages)
      val timed = RetailStreaming.withEventTime(RetailStreaming.cleanTransactions(parsed))
      val hourly = RetailStreaming.aggregateHourlySales(RetailStreaming.deduplicateTransactions(timed))
      require(hourly.schema("HourlyTotalSales").dataType == DecimalType(38, 8))

      val query = hourly.writeStream
        .format("memory")
        .queryName("retail_hourly_window_test")
        .outputMode("append")
        .option("checkpointLocation", checkpoint.toUri.toString)
        .start()

      try {
        def sendBatch(number: Int, sales: String*): Unit = {
          val staged = root.resolve(s"batch-$number.jsonl")
          Files.writeString(staged, sales.mkString("\n") + "\n", UTF_8)
          Files.move(staged, input.resolve(staged.getFileName), StandardCopyOption.ATOMIC_MOVE)
          query.processAllAvailable()
        }

        def results = spark.table(query.name).collect().map { row =>
          val start = row.getAs[Timestamp]("WindowStart").toInstant
          val end = row.getAs[Timestamp]("WindowEnd").toInstant
          require(end == start.plusSeconds(3600), "Expected a one-hour window")
          val country = row.getAs[String]("Country")
          val total = row.getAs[java.math.BigDecimal]("HourlyTotalSales").toPlainString
          val returnAmount = row.getAs[java.math.BigDecimal]("HourlyReturnAmount").toPlainString
          (start, country, total, returnAmount, row.getAs[Long]("ReturnCount"), row.getAs[Long]("TransactionCount"))
        }.toSet

        sendBatch(1,
          sale("one", "08:00:00", "United Kingdom", "1.2345", "0.6789"),
          sale("one", "08:00:00", "United Kingdom", "1.2345", "0.6789"),
          sale("return-line", "08:30:00", "United Kingdom", "-2", "1.25"),
          sale("two", "08:45:00", "France", "3", "0.30"),
          sale("three", "08:55:00", "United Kingdom", "2", "1.25"),
          sale("C004", "08:58:00", "United Kingdom", "100", "1"))
        require(results.isEmpty, "Append must wait for the watermark before emitting a window")

        sendBatch(2, sale("within-watermark", "08:50:00", "United Kingdom", "1", "0.20"))
        require(results.isEmpty, "The older event should update a window that is still open")

        sendBatch(3,
          sale("at-boundary", "09:00:00", "United Kingdom", "2", "1.25"),
          sale("advance-watermark", "09:11:00", "United Kingdom", "1", "1.50"))
        val hour08 = Instant.parse("2010-12-01T08:00:00Z")
        val closed = Set((hour08, "United Kingdom", "3.53810205", "2.50000000", 1L, 4L),
          (hour08, "France", "0.90000000", "0.00000000", 0L, 1L))
        require(results == closed, s"The first hour must close with correct totals and country groups: actual=$results expected=$closed")
        val removedAfterClose = query.recentProgress.flatMap(_.stateOperators).map(_.numRowsRemoved).sum
        require(removedAfterClose >= 2, "Expected Spark to evict the two finalized groups")

        sendBatch(4, sale("too-late", "08:59:00", "United Kingdom", "100", "1"))
        val dropped = query.recentProgress.flatMap(_.stateOperators).map(_.numRowsDroppedByWatermark).sum
        require(dropped == 1 && results == closed, "The event for the closed hour must be dropped")

        sendBatch(5, sale("advance-again", "10:11:00", "United Kingdom", "1", "1"))
        val hour09 = Instant.parse("2010-12-01T09:00:00Z")
        require(results == (closed + ((hour09, "United Kingdom", "4.00000000", "0.00000000", 0L, 2L))),
          "An event at the hour boundary belongs to the next hour")
        require(spark.table(query.name).count() == 3, "Final groups must be emitted once")

        spark.table(query.name).orderBy("WindowStart", "Country").show(truncate = false)
        println(s"Retail window checks passed: 3 final groups, $dropped event dropped, $removedAfterClose groups evicted at first close")
      } finally {
        query.stop()
      }
    } finally {
      spark.stop()
    }
  }

  private def sale(invoice: String, time: String, country: String, quantity: String, price: String): String =
    s"""{"InvoiceNo":"$invoice","StockCode":"A1","Description":null,"Quantity":$quantity,"InvoiceDate":"2010-12-01T$time","UnitPrice":$price,"CustomerID":null,"Country":"$country","EventId":"$invoice"}"""
}
