import java.time.Duration
import java.time.format.DateTimeFormatter
import java.util.Properties
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.LockSupport

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.kafka.clients.producer.{Callback, KafkaProducer, ProducerConfig, ProducerRecord, RecordMetadata}
import org.apache.kafka.common.serialization.StringSerializer
import scala.collection.mutable.ArrayBuffer

import scala.util.control.NonFatal

object Producer {
  private val BootstrapServers = "localhost:9092"
  private val Topic = "retail-transactions"
  private val DefaultRate = 100L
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
    val successful = new AtomicLong(0)
    val failed = new AtomicLong(0)
    val rateInterval = math.max(1L, 1_000_000_000L / rate)
    var nextSendAt = System.nanoTime()
    var attempted = 0L
    var readFailure: Option[Throwable] = None

    try {
      ExcelReader.foreachRecord(path)(_ => ()) { transaction =>
        if (maxRecords.forall(attempted < _)) {
          val json = toJson(transaction)
          nextSendAt = waitForSlot(nextSendAt, rateInterval)
          attempted += 1
          try {
            producer.send(new ProducerRecord[String, String](Topic, json), new Callback {
              override def onCompletion(metadata: RecordMetadata, exception: Exception): Unit = {
                if (exception == null) successful.incrementAndGet()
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
      }
    } catch {
      case NonFatal(error) =>
        readFailure = Some(error)
        System.err.println(s"Producer stopped: ${error.getMessage}")
    } finally {
      try producer.flush()
      catch { case NonFatal(error) => System.err.println(s"Kafka flush failed: ${error.getMessage}") }
      try producer.close(Duration.ofSeconds(30))
      catch { case NonFatal(error) => System.err.println(s"Kafka close failed: ${error.getMessage}") }
      println(s"Records attempted: $attempted")
      println(s"Records sent successfully: ${successful.get()}")
      println(s"Records failed: ${failed.get()}")
    }

    readFailure.foreach(error => throw new RuntimeException("Excel reading failed", error))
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
    val batch = ArrayBuffer.empty[RetailTransaction]
    val intervalNanos = intervalSeconds * 1_000_000_000L
    var nextBatchAt = System.nanoTime()
    var batchNumber = 0L
    var attempted = 0L
    var sent = 0L
    var failed = 0L
    var readFailure: Option[Throwable] = None

    def publishBatch(): Unit = {
      if (batch.nonEmpty) {
        waitUntil(nextBatchAt)
        val rows = batch.toVector
        batch.clear()
        rows.foreach { transaction =>
          attempted += 1
          try {
            producer.send(new ProducerRecord[String, String](Topic, toJson(transaction)), new Callback {
              override def onCompletion(metadata: RecordMetadata, exception: Exception): Unit = {
                if (exception == null) sent += 1
                else {
                  failed += 1
                  System.err.println(s"Kafka send failed: ${exception.getMessage}")
                }
              }
            })
          } catch {
            case NonFatal(error) =>
              failed += 1
              System.err.println(s"Kafka send failed: ${error.getMessage}")
          }
        }
        producer.flush()
        batchNumber += 1
        println(s"Batch $batchNumber: sent ${rows.size} records to Kafka")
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
      println(s"Records attempted: $attempted; sent: $sent; failed: $failed")
    }

    readFailure.foreach(error => throw new RuntimeException("Excel reading failed", error))
  }

  private def waitUntil(due: Long): Unit = {
    var remaining = due - System.nanoTime()
    while (remaining > 0) {
      LockSupport.parkNanos(remaining)
      if (Thread.currentThread().isInterrupted) throw new InterruptedException("Producer interrupted")
      remaining = due - System.nanoTime()
    }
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
    jsonMapper.writeValueAsString(json)
  }

  private def putText(json: com.fasterxml.jackson.databind.node.ObjectNode, name: String, value: Option[String]): Unit =
    value match {
      case Some(text) => json.put(name, text)
      case None => json.putNull(name)
    }

  private def waitForSlot(nextDue: Long, interval: Long): Long = {
    var remaining = nextDue - System.nanoTime()
    while (remaining > 0) {
      LockSupport.parkNanos(remaining)
      if (Thread.currentThread().isInterrupted) throw new InterruptedException("Producer interrupted")
      remaining = nextDue - System.nanoTime()
    }
    math.max(nextDue, System.nanoTime()) + interval
  }
}
