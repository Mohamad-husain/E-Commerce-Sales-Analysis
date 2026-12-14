import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, current_timestamp}
import org.apache.spark.sql.types.DecimalType
import org.apache.spark.sql.streaming.Trigger
import org.apache.spark.sql.streaming.{StreamingQueryListener, StreamingQueryProgress}
import org.apache.kafka.clients.admin.{AdminClient, ListOffsetsOptions, OffsetSpec}
import org.apache.kafka.common.TopicPartition
import com.fasterxml.jackson.databind.ObjectMapper
import java.util.{HashMap, Properties}
import java.util.concurrent.TimeUnit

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
  private val MongoUri = sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017")
  private val Database = sys.env.getOrElse("MONGODB_DB", "retail")
  private val Collection = "hourly_sales"
  private val KeyFields = "WindowStart,WindowEnd,Country"

  // MongoDB Decimal128 holds at most 34 significant digits; Spark's sum gives decimal(38,8).
  private val SalesType = DecimalType(34, 8)

  // Checkpoint for the stream mode; the team's .gitignore already excludes checkpoints/.
  private val StreamCheckpoint = sys.env.getOrElse("SPARK_CHECKPOINT_DIR", "checkpoints/mongo-hourly-sales-v3")

  def main(args: Array[String]): Unit = {
    val mode = args.headOption.getOrElse("batch")
    require(mode == "batch" || mode == "stream", s"Unknown mode '$mode'. Use 'batch' or 'stream'.")

    val spark = SparkSession.builder()
      .appName(s"Retail Hourly Sales to MongoDB ($mode)")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.sql.shuffle.partitions", sys.env.getOrElse("SPARK_SHUFFLE_PARTITIONS", "2"))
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
      .withColumn("HourlyReturnAmount", col("HourlyReturnAmount").cast(SalesType))
  }

  /** Upserts one DataFrame of hourly rows into MongoDB. */
  def writeToMongo(hourly: DataFrame): Unit = {
    hourly.withColumn("UpdatedAt", current_timestamp()).write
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
      .option("kafka.bootstrap.servers", sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
      .option("subscribe", sys.env.getOrElse("KAFKA_TOPIC", "retail-transactions"))
      .option("startingOffsets", "earliest")
      .load()
      .selectExpr("CAST(value AS STRING) AS json")

    val parsed = RetailStreaming.parseTransactions(jsonMessages)
    val cleanSales = RetailStreaming.cleanTransactions(parsed)
    val uniqueSales = RetailStreaming.deduplicateTransactions(RetailStreaming.withEventTime(cleanSales))
    val hourly = hourlyForMongo(uniqueSales)

    val triggerText = sys.env.getOrElse("SPARK_TRIGGER_INTERVAL", "5 seconds")
    val triggerMillis = triggerIntervalMillis(triggerText)
    val listener = new StreamingMetricsListener(sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
      sys.env.getOrElse("KAFKA_TOPIC", "retail-transactions"), triggerMillis)
    spark.streams.addListener(listener)
    val query = hourly.writeStream
      // Upsert the current partial value each trigger so the dashboard can show
      // an hour while its transactions are still arriving.
      .outputMode("update")
      .trigger(Trigger.ProcessingTime(triggerText))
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

  private def triggerIntervalMillis(value: String): Long = {
    val interval = scala.concurrent.duration.Duration(value)
    require(interval.isFinite && interval.toMillis > 0,
      s"SPARK_TRIGGER_INTERVAL must be a finite positive duration: '$value'")
    interval.toMillis
  }

  private final class StreamingMetricsListener(bootstrap: String, topic: String, triggerMillis: Long)
      extends StreamingQueryListener {
    private val mapper = new ObjectMapper()
    private var totalRows = 0L

    override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = {
      PipelineMetricsStore.replace("spark", "status" -> "running", "topic" -> topic,
        "triggerIntervalMs" -> triggerMillis, "totalInputRows" -> 0L, "kafkaBacklog" -> null)
      println(s"Spark stream started; topic=$topic trigger=$triggerMillis ms; no maxOffsetsPerTrigger cap")
    }

    override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit = {
      val p = event.progress
      totalRows += p.numInputRows
      val now = System.currentTimeMillis()
      val executionMs = Option(p.durationMs.get("triggerExecution")).map(_.longValue()).getOrElse(0L)
      // This is execution time beyond the configured trigger interval, not scheduler queue delay.
      val triggerOverrunMs = math.max(0L, executionMs - triggerMillis)
      val backlog = kafkaBacklog(p)
      val backlogText = backlog.map(_.toString).getOrElse("unavailable")
      val startOffsets = p.sources.map(_.startOffset).mkString(";")
      val endOffsets = p.sources.map(_.endOffset).mkString(";")
      println(f"Spark Progress: batch=${p.batchId} rows=${p.numInputRows} input=${p.inputRowsPerSecond}%.1f rows/sec processed=${p.processedRowsPerSecond}%.1f rows/sec execution=${executionMs} ms triggerOverrun=$triggerOverrunMs ms kafkaBacklog=$backlogText eventTime=${p.eventTime} offsets=$startOffsets -> $endOffsets")
      PipelineMetricsStore.replace("spark", "status" -> "running", "topic" -> topic, "batchId" -> p.batchId,
        "numInputRows" -> p.numInputRows, "totalInputRows" -> totalRows,
        "inputRowsPerSecond" -> p.inputRowsPerSecond, "processedRowsPerSecond" -> p.processedRowsPerSecond,
        "durationMs" -> p.durationMs.toString, "executionDurationMs" -> executionMs,
        "schedulingDelayMs" -> triggerOverrunMs, "triggerIntervalMs" -> triggerMillis,
        "eventTime" -> p.eventTime.toString, "sources" -> p.sources.map(_.description).mkString("; "),
        "startOffsets" -> startOffsets, "endOffsets" -> endOffsets,
        "kafkaBacklog" -> backlog.map(Long.box).orNull, "backlogStatus" -> (if (backlog.isDefined) "available" else "unavailable"),
        "updatedAtMs" -> now)
    }

    override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit =
      PipelineMetricsStore.replace("spark", "status" -> (if (event.exception.isDefined) "failed" else "stopped"),
        "exception" -> event.exception.getOrElse(""))

    private def kafkaBacklog(progress: StreamingQueryProgress): Option[Long] = {
      val ends = progress.sources.flatMap(source => parseOffsets(source.endOffset)).toMap
      if (ends.isEmpty) return None
      var admin: AdminClient = null
      try {
        val props = new Properties(); props.put("bootstrap.servers", bootstrap)
        admin = AdminClient.create(props)
        val requests = new HashMap[TopicPartition, OffsetSpec]()
        ends.keys.foreach(tp => requests.put(tp, OffsetSpec.latest()))
        val latest = admin.listOffsets(requests, new ListOffsetsOptions()).all().get(5, TimeUnit.SECONDS)
        Some(ends.iterator.map { case (tp, end) => math.max(0L, latest.get(tp).offset() - end) }.sum)
      } catch { case e: Exception => System.err.println(s"Kafka backlog unavailable: ${e.getMessage}"); None }
      finally if (admin != null) admin.close(java.time.Duration.ofSeconds(2))
    }

    private def parseOffsets(raw: String): Map[TopicPartition, Long] = try {
      val root = mapper.readTree(raw)
      import scala.collection.JavaConverters._
      root.fields().asScala.flatMap { topicNode =>
        topicNode.getValue.fields().asScala.map(p => new TopicPartition(topicNode.getKey, p.getKey.toInt) -> p.getValue.asLong())
      }.toMap
    } catch { case _: Exception => Map.empty }
  }
}
