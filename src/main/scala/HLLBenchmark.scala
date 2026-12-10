import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.sql.Timestamp

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{approx_count_distinct, col, countDistinct, window}

object HLLBenchmark {
  private val RelativeStandardDeviation = 0.05
  private val SampleSizes = Seq(10000, 50000, 100000)

  private final case class CountResult(rows: Array[Row], elapsedNanos: Long, peakExecutionMemory: Long)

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
      val listener = new PeakExecutionMemoryListener
      spark.sparkContext.addSparkListener(listener)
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
        val fullSales = RetailStreaming.withEventTime(cleanSales).cache()
        val fullRecordCount = fullSales.count()

        SampleSizes.filter(_ < fullRecordCount).foreach { size =>
          val sample = fullSales.limit(size).cache()
          try {
            benchmarkDataset(size.toString, sample.count(), sample, spark, listener)
          } finally {
            sample.unpersist()
          }
        }

        benchmarkDataset("Full", fullRecordCount, fullSales, spark, listener)
        fullSales.unpersist()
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

  private def benchmarkDataset(
      label: String,
      recordCount: Long,
      sales: DataFrame,
      spark: SparkSession,
      listener: PeakExecutionMemoryListener
  ): Unit = {
    val exact = measureCount(exactCount(sales), s"hll-$label-exact", spark, listener)
    val approximate = measureCount(approximateCount(sales), s"hll-$label-approximate", spark, listener)

    val approximateByGroup = approximate.rows.map { row =>
      val key = (
        row.getAs[Timestamp]("WindowStart"),
        row.getAs[Timestamp]("WindowEnd"),
        row.getAs[String]("Country")
      )
      key -> row.getAs[Long]("ApproxCustomerCount")
    }.toMap

    val relativeErrors = exact.rows.flatMap { row =>
      val exactValue = row.getAs[Long]("ExactCustomerCount")
      if (exactValue == 0L) {
        None
      } else {
        val key = (
          row.getAs[Timestamp]("WindowStart"),
          row.getAs[Timestamp]("WindowEnd"),
          row.getAs[String]("Country")
        )
        val approximateValue = approximateByGroup(key)
        Some(math.abs(approximateValue - exactValue).toDouble / exactValue)
      }
    }

    val meanError = if (relativeErrors.isEmpty) None else Some(relativeErrors.sum / relativeErrors.length * 100.0)
    val exactMillis = exact.elapsedNanos / 1000000.0
    val approximateMillis = approximate.elapsedNanos / 1000000.0
    val exactPeakMegabytes = exact.peakExecutionMemory / (1024.0 * 1024.0)
    val approximatePeakMegabytes = approximate.peakExecutionMemory / (1024.0 * 1024.0)

    import spark.implicits._
    Seq((label, recordCount, exactMillis, approximateMillis, exactPeakMegabytes, approximatePeakMegabytes, meanError))
      .toDF("Dataset", "Records", "ExactTimeMs", "HllTimeMs", "ExactPeakMemoryMB", "HllPeakMemoryMB", "MeanRelativeErrorPct")
      .write
      .format("mongodb")
      .mode("append")
      .option("database", "retail")
      .option("collection", "hll_benchmark")
      .option("operationType", "replace")
      .option("idFieldList", "Dataset")
      .option("upsertDocument", "true")
      .save()
  }

  private def measureCount(
      counts: DataFrame,
      groupId: String,
      spark: SparkSession,
      listener: PeakExecutionMemoryListener
  ): CountResult = {
    listener.begin(groupId)
    spark.sparkContext.setJobGroup(groupId, groupId)

    try {
      val started = System.nanoTime()
      val rows = counts.collect()
      val elapsed = System.nanoTime() - started
      val peakExecutionMemory = listener.awaitPeakExecutionMemory()
      CountResult(rows, elapsed, peakExecutionMemory)
    } finally {
      spark.sparkContext.clearJobGroup()
    }
  }
}
