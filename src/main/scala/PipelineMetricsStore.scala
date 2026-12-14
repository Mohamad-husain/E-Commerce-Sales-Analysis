import java.util.Date
import java.util.concurrent.{ArrayBlockingQueue, CountDownLatch, TimeUnit}
import com.mongodb.client.MongoClients
import com.mongodb.client.model.ReplaceOptions
import org.bson.Document

/** Best-effort live telemetry shared by the producer, Spark listener and dashboard. */
object PipelineMetricsStore {
  private val uri = sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017")
  private val database = sys.env.getOrElse("MONGODB_DB", "retail")
  private val collection = "pipeline_metrics"
  private sealed trait Task
  private final case class Write(component: String, fields: Seq[(String, Any)]) extends Task
  private final case class Barrier(done: CountDownLatch) extends Task
  private val queue = new ArrayBlockingQueue[Task](128)

  private val worker = new Thread(() => {
    var client: com.mongodb.client.MongoClient = null
    try {
      while (true) queue.take() match {
        case Write(component, fields) =>
          try {
            if (client == null) client = MongoClients.create(uri)
            val doc = new Document("_id", component).append("component", component).append("updatedAt", new Date())
            fields.foreach { case (key, value) => doc.append(key, value) }
            client.getDatabase(database).getCollection(collection)
              .replaceOne(new Document("_id", component), doc, new ReplaceOptions().upsert(true))
          } catch { case e: Exception => System.err.println(s"Pipeline telemetry write failed ($component): ${e.getMessage}") }
        case Barrier(done) => done.countDown()
      }
    } finally if (client != null) client.close()
  }, "pipeline-metrics-writer")
  worker.setDaemon(true)
  worker.start()

  def replace(component: String, fields: (String, Any)*): Unit = {
    queue.offer(Write(component, fields.toSeq))
  }

  def flush(timeoutSeconds: Long = 10L): Boolean = {
    val done = new CountDownLatch(1)
    if (!queue.offer(Barrier(done), timeoutSeconds, TimeUnit.SECONDS)) false
    else done.await(timeoutSeconds, TimeUnit.SECONDS)
  }
}
