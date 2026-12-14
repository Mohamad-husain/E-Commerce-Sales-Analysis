import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, StandardCopyOption}
import java.sql.Timestamp
import java.time.Instant

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQuery

object RetailRecoveryTest {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Retail Checkpoint Recovery Checks")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", "2")
      .getOrCreate()

    try {
      spark.sparkContext.setLogLevel("WARN")
      val root = Files.createTempDirectory("retail-recovery-test-")
      val input = Files.createDirectory(root.resolve("input"))
      val checkpoint = root.resolve("checkpoint")
      val output = root.resolve("output")
      println(s"Recovery checkpoint: $checkpoint")
      println(s"Recovery Parquet output: $output")

      def startQuery(): StreamingQuery = {
        val inputRows = spark.readStream.text(input.toUri.toString).toDF("json")
        val transactions = RetailStreaming.parseTransactions(inputRows)
        val sales = RetailStreaming.deduplicateTransactions(
          RetailStreaming.withEventTime(RetailStreaming.cleanTransactions(transactions)))
        RetailStreaming.aggregateHourlySales(sales).writeStream
          .format("parquet")
          .outputMode("append")
          .option("checkpointLocation", checkpoint.toUri.toString)
          .start(output.toUri.toString)
      }

      def addFile(name: String, rows: String*): Unit = {
        val staged = root.resolve(name)
        Files.writeString(staged, rows.mkString("\n") + "\n", UTF_8)
        Files.move(staged, input.resolve(name), StandardCopyOption.ATOMIC_MOVE)
      }

      def finalizedRows() = spark.read.parquet(output.toUri.toString).collect().map { row =>
        val start = row.getAs[Timestamp]("WindowStart").toInstant
        require(row.getAs[Timestamp]("WindowEnd").toInstant == start.plusSeconds(3600))
        val sales = row.getAs[java.math.BigDecimal]("HourlyTotalSales").toPlainString
        (start, row.getAs[String]("Country"), sales, row.getAs[Long]("TransactionCount"))
      }.toSeq

      addFile("first.jsonl",
        sale("one", "07:45:00", "United Kingdom", "2", "4"),
        sale("two", "08:05:00", "United Kingdom", "2", "1.25"),
        sale("two", "08:05:00", "United Kingdom", "2", "1.25"),
        sale("three", "08:20:00", "France", "3", "0.30"),
        sale("four", "08:55:00", "United Kingdom", "1.2345", "0.6789"))

      val first = startQuery()
      val lastCommittedBatch = try {
        first.processAllAvailable()
        require(first.recentProgress.map(_.numInputRows).sum == 5)
        require(first.lastProgress.stateOperators.exists(_.numRowsTotal == 2),
          "Two open country groups must be in the state store before restarting")
        first.lastProgress.batchId
      } finally first.stop()

      val hour07 = Instant.parse("2010-12-01T07:00:00Z")
      val hour08 = hour07.plusSeconds(3600)
      val firstResult = (hour07, "United Kingdom", "8.00000000", 1L)
      require(finalizedRows() == Seq(firstResult), "Expected one committed result before restarting")

      val resumed = startQuery()
      try {
        require(resumed.id == first.id && resumed.runId != first.runId,
          "Expected a new run of the query identified by the same checkpoint")
        addFile("second.jsonl",
          sale("four", "08:55:00", "United Kingdom", "1.2345", "0.6789"),
          sale("five", "08:50:00", "United Kingdom", "1", "0.20"),
          sale("six", "09:11:00", "United Kingdom", "1", "1.50"))
        resumed.processAllAvailable()
        val dataBatches = resumed.recentProgress.filter(_.numInputRows > 0)
        require(dataBatches.map(_.numInputRows).sum == 3 && dataBatches.forall(_.batchId > lastCommittedBatch),
          "The restarted query must read the new file and preserve checkpoint progress")
      } finally resumed.stop()

      val expected = Set(firstResult, (hour08, "France", "0.90000000", 1L),
        (hour08, "United Kingdom", "3.53810205", 3L))
      val actual = finalizedRows()
      require(actual.size == expected.size && actual.toSet == expected,
        "Expected the existing Parquet row exactly once and both aggregates from recovered state")
      require(Files.isDirectory(output.resolve("_spark_metadata")), "Parquet sink commit log is missing")

      spark.read.parquet(output.toUri.toString).orderBy("WindowStart", "Country").show(truncate = false)
      println("Retail recovery/dedup checks passed: 5 initial rows, 3 restart rows (including replay), 3 unique finalized groups")
    } finally spark.stop()
  }

  private def sale(invoice: String, time: String, country: String, quantity: String, price: String): String =
    s"""{"InvoiceNo":"$invoice","StockCode":"A1","Description":null,"Quantity":$quantity,"InvoiceDate":"2010-12-01T$time","UnitPrice":$price,"CustomerID":null,"Country":"$country","EventId":"$invoice"}"""
}
