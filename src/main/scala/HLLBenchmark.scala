import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.sql.Timestamp

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{approx_count_distinct, col, countDistinct, when, window}
import org.apache.spark.sql.types.{ArrayType, DoubleType, IntegerType, LongType, StringType, StructField, StructType}

object HLLBenchmark {
  private val RelativeStandardDeviation = 0.05
  private val SampleSizes = Seq(10000, 50000, 100000)
  private val WarmupRuns = 1
  private val MeasuredRuns = 3
  private val MongoUri = sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017")
  private val Database = sys.env.getOrElse("MONGODB_DB", "retail")
  private val benchmarkSchema = StructType(Seq(
    StructField("Dataset", StringType, nullable = false),
    StructField("Records", LongType, nullable = false),
    StructField("ExactCountTotal", DoubleType, nullable = false),
    StructField("HllCountTotal", DoubleType, nullable = false),
    StructField("ExactTimeMs", DoubleType, nullable = false),
    StructField("HllTimeMs", DoubleType, nullable = false),
    StructField("ExactTimeMinMs", DoubleType, nullable = false),
    StructField("ExactTimeMaxMs", DoubleType, nullable = false),
    StructField("HllTimeMinMs", DoubleType, nullable = false),
    StructField("HllTimeMaxMs", DoubleType, nullable = false),
    StructField("ExactPeakMemoryMB", DoubleType, nullable = false),
    StructField("HllPeakMemoryMB", DoubleType, nullable = false),
    StructField("MeanRelativeErrorPct", DoubleType, nullable = false),
    StructField("MinRelativeErrorPct", DoubleType, nullable = false),
    StructField("MaxRelativeErrorPct", DoubleType, nullable = false),
    StructField("ExactRunTimesMs", ArrayType(DoubleType, containsNull = false), nullable = false),
    StructField("HllRunTimesMs", ArrayType(DoubleType, containsNull = false), nullable = false),
    StructField("BenchmarkRuns", IntegerType, nullable = false),
    StructField("WarmupRuns", IntegerType, nullable = false),
    StructField("MemoryMetric", StringType, nullable = false)
  ))

  private final case class CountResult(rows: Array[Row], elapsedNanos: Long, peakExecutionMemory: Long)
  private final case class BenchmarkResult(
      Dataset: String,
      Records: Long,
      ExactCountTotal: Double,
      HllCountTotal: Double,
      ExactTimeMs: Double,
      HllTimeMs: Double,
      ExactTimeMinMs: Double,
      ExactTimeMaxMs: Double,
      HllTimeMinMs: Double,
      HllTimeMaxMs: Double,
      ExactPeakMemoryMB: Double,
      HllPeakMemoryMB: Double,
      MeanRelativeErrorPct: Double,
      MinRelativeErrorPct: Double,
      MaxRelativeErrorPct: Double,
      ExactRunTimesMs: Seq[Double],
      HllRunTimesMs: Seq[Double],
      BenchmarkRuns: Int,
      WarmupRuns: Int,
      MemoryMetric: String
  )

  def main(args: Array[String]): Unit = {
    val path = args.headOption.getOrElse(ExcelReader.DefaultPath)
    val spark = SparkSession.builder()
      .appName("Hourly Customer Count Benchmark")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", sys.env.getOrElse("SPARK_SHUFFLE_PARTITIONS", "2"))
      .config("spark.mongodb.write.connection.uri", MongoUri)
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
      .agg(countDistinct(when(col("Quantity") > 0, col("CustomerID"))).as("ExactCustomerCount"))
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
        approx_count_distinct(when(col("Quantity") > 0, col("CustomerID")), RelativeStandardDeviation).as("ApproxCustomerCount")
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
    // Warm both plans once so class loading/JIT startup is excluded from timed runs.
    measureCount(exactCount(sales), s"hll-$label-exact-warmup", spark, listener)
    measureCount(approximateCount(sales), s"hll-$label-approximate-warmup", spark, listener)
    val exactRuns = Vector.newBuilder[CountResult]
    val approximateRuns = Vector.newBuilder[CountResult]
    (0 until MeasuredRuns).foreach { run =>
      // Alternate order to reduce systematic first/second-method bias.
      if (run % 2 == 0) {
        exactRuns += measureCount(exactCount(sales), s"hll-$label-exact-$run", spark, listener)
        approximateRuns += measureCount(approximateCount(sales), s"hll-$label-approximate-$run", spark, listener)
      } else {
        approximateRuns += measureCount(approximateCount(sales), s"hll-$label-approximate-$run", spark, listener)
        exactRuns += measureCount(exactCount(sales), s"hll-$label-exact-$run", spark, listener)
      }
    }
    val measuredExact = exactRuns.result()
    val measuredApproximate = approximateRuns.result()
    val errors = measuredExact.zip(measuredApproximate).map { case (exact, approximate) =>
      val approximateByGroup = approximate.rows.map { row =>
        val key = (row.getAs[Timestamp]("WindowStart"), row.getAs[Timestamp]("WindowEnd"), row.getAs[String]("Country"))
        key -> row.getAs[Long]("ApproxCustomerCount")
      }.toMap
      val relativeErrors = exact.rows.flatMap { row =>
        val exactValue = row.getAs[Long]("ExactCustomerCount")
        if (exactValue == 0L) None
        else {
          val key = (row.getAs[Timestamp]("WindowStart"), row.getAs[Timestamp]("WindowEnd"), row.getAs[String]("Country"))
          Some(math.abs(approximateByGroup(key) - exactValue).toDouble / exactValue)
        }
      }
      if (relativeErrors.isEmpty) 0.0 else relativeErrors.sum / relativeErrors.length * 100.0
    }
    def millis(result: CountResult): Double = result.elapsedNanos / 1000000.0
    def average(values: Seq[Double]): Double = values.sum / values.size
    def peakMemory(values: Seq[CountResult]): Double = values.map(_.peakExecutionMemory).max / (1024.0 * 1024.0)
    val exactTimes = measuredExact.map(millis)
    val approximateTimes = measuredApproximate.map(millis)
    val exactCounts = measuredExact.map(_.rows.map(_.getAs[Long]("ExactCustomerCount")).sum.toDouble)
    val approximateCounts = measuredApproximate.map(_.rows.map(_.getAs[Long]("ApproxCustomerCount")).sum.toDouble)
    val benchmark = BenchmarkResult(
      label, recordCount, average(exactCounts), average(approximateCounts),
      average(exactTimes), average(approximateTimes), exactTimes.min, exactTimes.max,
      approximateTimes.min, approximateTimes.max, peakMemory(measuredExact), peakMemory(measuredApproximate),
      average(errors), errors.min, errors.max, exactTimes, approximateTimes, MeasuredRuns, WarmupRuns,
      "max Spark TaskMetrics.peakExecutionMemory across tasks and measured runs; not JVM/process memory"
    )

    // Avoid Spark's generated product encoder for this private nested case class.
    // A Row with an explicit schema keeps Spark code generation enabled.
    val resultRow = Row.fromSeq(benchmark.productIterator.toSeq)
    spark.createDataFrame(spark.sparkContext.parallelize(Seq(resultRow)), benchmarkSchema)
      .write
      .format("mongodb")
      .mode("append")
      .option("connection.uri", MongoUri)
      .option("database", Database)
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
