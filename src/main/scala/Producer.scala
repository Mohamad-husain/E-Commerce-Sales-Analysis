import java.time.Duration
import java.time.format.DateTimeFormatter
import java.util.Properties
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.{ArrayBlockingQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.locks.LockSupport

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.producer.{Callback, KafkaProducer, ProducerConfig, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.serialization.StringSerializer
import scala.collection.mutable.ArrayBuffer

import scala.util.control.NonFatal

object Producer {
  private val BootstrapServers = sys.env.getOrElse("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
  private val Topic = sys.env.getOrElse("KAFKA_TOPIC", "retail-transactions")
  private val DefaultRate = sys.env.get("PRODUCER_RATE").flatMap(_.toLongOption).getOrElse(100L)
  private val jsonMapper = new ObjectMapper()

  /** Usage: Producer [recordsPerSecond=100] [maxRecords=all] [excelPath]
    *        Producer paced [recordsPerBatch=5000] [intervalSeconds=30] [excelPath]
    */
  def main(args: Array[String]): Unit = {
    if (args.headOption.contains("paced")) {
      val recordsPerBatch = args.lift(1).map(_.toInt).getOrElse(5000)
      val intervalSeconds = args.lift(2).map(_.toLong).getOrElse(30L)
      val path = args.lift(3).getOrElse(ExcelReader.DefaultPath)
      require(recordsPerBatch > 0, "recordsPerBatch must be greater than zero")
      require(intervalSeconds > 0, "intervalSeconds must be greater than zero")
      runPaced(recordsPerBatch, intervalSeconds, path)
      return
    }

    val rate = args.lift(0).map(_.toLong).getOrElse(DefaultRate)
    val maxRecords = args.lift(1).map(_.toLong)
    val path = args.lift(2).getOrElse(ExcelReader.DefaultPath)
    require(rate > 0, "recordsPerSecond must be greater than zero")
    require(maxRecords.forall(_ >= 0), "maxRecords cannot be negative")

    val properties = new Properties()
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BootstrapServers)
    properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    properties.put(ProducerConfig.ACKS_CONFIG, "all")
    properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")

    val producer = new KafkaProducer[String, String](properties)
    println(s"Kafka producer topic: $Topic; bootstrap: $BootstrapServers; acks=all; idempotence=true")
    val successful = new AtomicLong(0)
    val failed = new AtomicLong(0)
    val firstSendAt = new AtomicLong(0L)
    val lastAckAt = new AtomicLong(0L)
    val startedAt = System.nanoTime()
    val rateInterval = math.max(1L, 1_000_000_000L / rate)
    var nextSendAt = System.nanoTime()
    var attempted = 0L
    val totalRows = maxRecords.getOrElse(ExcelReader.countRecords(path))
    val targetRows = math.min(totalRows, maxRecords.getOrElse(Long.MaxValue))
    val queue = new ArrayBlockingQueue[RetailTransaction](math.max(1000, (rate * 10).min(10000L).toInt))
    val readerDone = new CountDownLatch(1)
    @volatile var readFailure: Option[Throwable] = None
    @volatile var stopping = false
    var completed = false
    val reader = new Thread(() => {
      try {
        var read = 0L
        ExcelReader.foreachRecordWhile(path)(_ => ()) { transaction =>
          if (read >= targetRows || stopping) false
          else {
            var offered = false
            while (!offered && !stopping) offered = queue.offer(transaction, 250, TimeUnit.MILLISECONDS)
            read += 1
            offered && read < targetRows
          }
        }
      } catch { case NonFatal(error) => readFailure = Some(error) }
      finally readerDone.countDown()
    }, "xlsx-producer-reader")
    reader.setDaemon(true)
    reader.start()
    val shutdownComplete = new CountDownLatch(1)
    val shutdownHook = new Thread(() => {
      stopping = true
      reader.interrupt()
      try {
        if (!shutdownComplete.await(35, TimeUnit.SECONDS)) {
          producer.flush()
          producer.close(Duration.ofSeconds(5))
        }
      } catch { case _: InterruptedException => Thread.currentThread().interrupt() }
    }, "producer-shutdown")
    Runtime.getRuntime.addShutdownHook(shutdownHook)
    var lastReportAt = System.nanoTime()
    var lastAckCount = 0L
    println(s"Producer target=$rate records/sec; source rows=$totalRows; records to publish=$targetRows; queue=${queue.remainingCapacity()}")

    try {
      while (!stopping && attempted < targetRows && (!readerDone.await(0, TimeUnit.MILLISECONDS) || !queue.isEmpty)) {
        val transaction = queue.poll(250, TimeUnit.MILLISECONDS)
        if (transaction != null) {
          val sendAt = waitForSlot(nextSendAt)
          firstSendAt.compareAndSet(0L, sendAt)
          attempted += 1
          try {
            producer.send(new ProducerRecord[String, String](Topic, toJson(transaction)), new Callback {
              override def onCompletion(metadata: RecordMetadata, exception: Exception): Unit = {
                if (exception == null) {
                  successful.incrementAndGet()
                  lastAckAt.accumulateAndGet(System.nanoTime(), math.max)
                } else {
                  failed.incrementAndGet()
                  System.err.println(s"Kafka send failed: ${exception.getMessage}")
                }
              }
            })
          } catch {
            case NonFatal(error) => failed.incrementAndGet(); System.err.println(s"Kafka send failed: ${error.getMessage}")
          }
          nextSendAt = math.max(nextSendAt + rateInterval, System.nanoTime())
        }
        val now = System.nanoTime()
        if (now - lastReportAt >= 5_000_000_000L) {
          val acknowledged = successful.get()
          val interval = (now - lastReportAt).toDouble / 1e9
          val currentRate = (acknowledged - lastAckCount) / interval
          val elapsed = (now - startedAt).toDouble / 1e9
          val avg = if (elapsed > 0) acknowledged / elapsed else 0.0
          val remaining = math.max(0L, targetRows - acknowledged)
          println(f"Producer Progress: attempted=$attempted acknowledged=$acknowledged failed=${failed.get()} target=$rate records/sec actual=$currentRate%.1f records/sec average=$avg%.1f remaining=$remaining")
          PipelineMetricsStore.replace("producer", "status" -> "running", "targetRecordsPerSecond" -> rate,
            "attempted" -> attempted, "acknowledged" -> acknowledged, "failed" -> failed.get(),
            "actualRecordsPerSecond" -> currentRate, "averageAcknowledgedRecordsPerSecond" -> avg,
            "totalRecords" -> targetRows, "remaining" -> remaining, "elapsedSeconds" -> elapsed)
          lastReportAt = now; lastAckCount = acknowledged
        }
      }
      readerDone.await()
      completed = attempted >= targetRows && readFailure.isEmpty
    } catch {
      case NonFatal(error) =>
        readFailure = Some(error)
        System.err.println(s"Producer stopped: ${error.getMessage}")
    } finally {
      stopping = true
      reader.interrupt()
      reader.join(5000)
      try producer.flush()
      catch { case NonFatal(error) => System.err.println(s"Kafka flush failed: ${error.getMessage}") }
      try producer.close(Duration.ofSeconds(30))
      catch { case NonFatal(error) => System.err.println(s"Kafka close failed: ${error.getMessage}") }
      println(s"Records attempted: $attempted")
      println(s"Records sent successfully: ${successful.get()}")
      println(s"Records failed: ${failed.get()}")
      println(s"Total source records remaining (unacknowledged): ${math.max(0L, targetRows - successful.get())}")
      PipelineMetricsStore.replace("producer", "status" -> (if (readFailure.isDefined || failed.get() > 0) "failed" else if (completed) "completed" else "stopped"),
        "targetRecordsPerSecond" -> rate, "attempted" -> attempted, "acknowledged" -> successful.get(),
        "failed" -> failed.get(), "actualRecordsPerSecond" -> (successful.get() / math.max(0.001, (System.nanoTime() - startedAt).toDouble / 1e9)),
        "totalRecords" -> targetRows, "remaining" -> math.max(0L, targetRows - successful.get()),
        "elapsedSeconds" -> ((System.nanoTime() - startedAt).toDouble / 1e9))
      PipelineMetricsStore.flush()
      printMetrics("rate-limited", rate, None, None, startedAt, attempted, successful.get(), failed.get(),
        firstSendAt.get(), lastAckAt.get())
      shutdownComplete.countDown()
      try Runtime.getRuntime.removeShutdownHook(shutdownHook) catch { case _: IllegalStateException => () }
    }

    readFailure.foreach(error => throw new RuntimeException("Excel reading failed", error))
    if (failed.get() > 0) throw new RuntimeException(s"Kafka failed to acknowledge ${failed.get()} records")
  }

  /** Replay a finite set of rows in batches, starting each batch at the given interval. */
  private def runPaced(recordsPerBatch: Int, intervalSeconds: Long, path: String): Unit = {
    val properties = new Properties()
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BootstrapServers)
    properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    properties.put(ProducerConfig.ACKS_CONFIG, "all")
    properties.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true")

    val producer = new KafkaProducer[String, String](properties)
    println(s"Kafka producer topic: $Topic; bootstrap: $BootstrapServers; acks=all; idempotence=true")
    val batch = ArrayBuffer.empty[RetailTransaction]
    val intervalNanos = intervalSeconds * 1_000_000_000L
    var nextBatchAt = System.nanoTime()
    var batchNumber = 0L
    var attempted = 0L
    val sent = new AtomicLong(0)
    val failed = new AtomicLong(0)
    val firstSendAt = new AtomicLong(0L)
    val lastAckAt = new AtomicLong(0L)
    val startedAt = System.nanoTime()
    var readFailure: Option[Throwable] = None

    def publishBatch(): Unit = {
      if (batch.nonEmpty) {
        waitUntil(nextBatchAt)
        val batchStartedAt = System.nanoTime()
        val rows = batch.toVector
        batch.clear()
        rows.foreach { transaction =>
          attempted += 1
          firstSendAt.compareAndSet(0L, System.nanoTime())
          try {
            producer.send(new ProducerRecord[String, String](Topic, toJson(transaction)), new Callback {
              override def onCompletion(metadata: RecordMetadata, exception: Exception): Unit = {
                if (exception == null) {
                  sent.incrementAndGet()
                  lastAckAt.accumulateAndGet(System.nanoTime(), math.max)
                }
                else {
                  failed.incrementAndGet()
                  System.err.println(s"Kafka send failed: ${exception.getMessage}")
                }
              }
            })
          } catch {
            case NonFatal(error) =>
              failed.incrementAndGet()
              System.err.println(s"Kafka send failed: ${error.getMessage}")
          }
        }
        producer.flush()
        batchNumber += 1
        println(s"Batch $batchNumber: sent ${rows.size} records to Kafka")
        val now = System.nanoTime()
        val batchRate = rows.size / math.max(0.001, (now - batchStartedAt).toDouble / 1e9)
        val elapsed = (now - startedAt).toDouble / 1e9
        PipelineMetricsStore.replace("producer", "status" -> "running", "mode" -> "paced",
          "batchSize" -> recordsPerBatch, "batchIntervalSeconds" -> intervalSeconds,
          "attempted" -> attempted, "acknowledged" -> sent.get(), "failed" -> failed.get(),
          "actualRecordsPerSecond" -> batchRate,
          "averageAcknowledgedRecordsPerSecond" -> (sent.get() / math.max(0.001, elapsed)),
          "elapsedSeconds" -> elapsed)
        nextBatchAt = System.nanoTime() + intervalNanos
      }
    }

    try {
      ExcelReader.foreachRecord(path)(_ => ()) { transaction =>
        batch += transaction
        if (batch.size >= recordsPerBatch) publishBatch()
      }
      publishBatch()
    } catch {
      case NonFatal(error) =>
        readFailure = Some(error)
        System.err.println(s"Producer stopped: ${error.getMessage}")
    } finally {
      try producer.flush()
      catch { case NonFatal(error) => System.err.println(s"Kafka flush failed: ${error.getMessage}") }
      try producer.close(Duration.ofSeconds(30))
      catch { case NonFatal(error) => System.err.println(s"Kafka close failed: ${error.getMessage}") }
      printMetrics("paced", 0L, Some(recordsPerBatch), Some(intervalSeconds), startedAt,
        attempted, sent.get(), failed.get(), firstSendAt.get(), lastAckAt.get())
      PipelineMetricsStore.replace("producer", "status" -> (if (readFailure.isDefined || failed.get() > 0) "failed" else "completed"),
        "mode" -> "paced", "batchSize" -> recordsPerBatch, "batchIntervalSeconds" -> intervalSeconds,
        "attempted" -> attempted, "acknowledged" -> sent.get(), "failed" -> failed.get(),
        "actualRecordsPerSecond" -> (sent.get() / math.max(0.001, (System.nanoTime() - startedAt).toDouble / 1e9)),
        "totalRecords" -> attempted, "remaining" -> 0L,
        "elapsedSeconds" -> ((System.nanoTime() - startedAt).toDouble / 1e9))
      PipelineMetricsStore.flush()
    }

    readFailure.foreach(error => throw new RuntimeException("Excel reading failed", error))
    if (failed.get() > 0) throw new RuntimeException(s"Kafka failed to acknowledge ${failed.get()} records")
  }

  private def waitUntil(due: Long): Unit = {
    var remaining = due - System.nanoTime()
    while (remaining > 0) {
      LockSupport.parkNanos(remaining)
      if (Thread.currentThread().isInterrupted) throw new InterruptedException("Producer interrupted")
      remaining = due - System.nanoTime()
    }
  }

  private def printMetrics(
      mode: String,
      targetRate: Long,
      batchSize: Option[Int],
      batchIntervalSeconds: Option[Long],
      startedAt: Long,
      attempted: Long,
      acknowledged: Long,
      failed: Long,
      firstSendAt: Long,
      lastAckAt: Long
  ): Unit = {
    val elapsedSeconds = math.max(1L, System.nanoTime() - startedAt).toDouble / 1_000_000_000.0
    val averageRate = acknowledged / elapsedSeconds
    println(s"Producer mode: $mode")
    println(s"Target records/second: ${if (targetRate > 0) targetRate.toString else "not rate-limited"}")
    println(s"Batch size: ${batchSize.map(_.toString).getOrElse("n/a")}")
    println(s"Batch interval seconds: ${batchIntervalSeconds.map(_.toString).getOrElse("n/a")}")
    println(f"Elapsed seconds (including Kafka acknowledgments): $elapsedSeconds%.3f")
    val activeSendSeconds = if (firstSendAt > 0 && lastAckAt >= firstSendAt)
      math.max(0.001, (lastAckAt - firstSendAt).toDouble / 1_000_000_000.0) else 0.0
    val activeSendRate = if (activeSendSeconds > 0) acknowledged / activeSendSeconds else 0.0
    println(f"Active send-to-ack interval seconds: $activeSendSeconds%.3f")
    println(f"Acknowledged records/second during active send: $activeSendRate%.2f")
    println(s"Records attempted: $attempted")
    println(s"Records acknowledged by Kafka: $acknowledged")
    println(s"Records failed: $failed")
    println(f"Average acknowledged records/second: $averageRate%.2f")
  }

  /** Exposed for a small serialization check as well as the Producer itself. */
  def toJson(transaction: RetailTransaction): String = {
    val json = jsonMapper.createObjectNode()
    putText(json, "InvoiceNo", transaction.invoiceNo)
    putText(json, "StockCode", transaction.stockCode)
    putText(json, "Description", transaction.description)
    json.put("Quantity", transaction.quantity.map(_.bigDecimal).orNull)
    json.put("InvoiceDate", transaction.invoiceDate.map(_.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME)).orNull)
    json.put("UnitPrice", transaction.unitPrice.map(_.bigDecimal).orNull)
    putText(json, "CustomerID", transaction.customerID)
    putText(json, "Country", transaction.country)
    putText(json, "EventId", transaction.eventId)
    jsonMapper.writeValueAsString(json)
  }

  private def putText(json: com.fasterxml.jackson.databind.node.ObjectNode, name: String, value: Option[String]): Unit =
    value match {
      case Some(text) => json.put(name, text)
      case None => json.putNull(name)
    }

  private def waitForSlot(nextDue: Long): Long = {
    var remaining = nextDue - System.nanoTime()
    while (remaining > 0) {
      LockSupport.parkNanos(remaining)
      if (Thread.currentThread().isInterrupted) throw new InterruptedException("Producer interrupted")
      remaining = nextDue - System.nanoTime()
    }
    math.max(nextDue, System.nanoTime())
  }
}
