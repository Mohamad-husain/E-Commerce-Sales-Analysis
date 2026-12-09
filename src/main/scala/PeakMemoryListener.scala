import java.util.concurrent.TimeUnit

import org.apache.spark.scheduler.{SparkListener, SparkListenerJobEnd, SparkListenerJobStart, SparkListenerTaskEnd}

import scala.collection.mutable

final class PeakExecutionMemoryListener extends SparkListener {
  private val activeJobs = mutable.Set.empty[Int]
  private val measuredStages = mutable.Set.empty[Int]
  private var measuredGroup: Option[String] = None
  private var sawJob = false
  private var peakExecutionMemory = 0L
  private var lastEventAt = 0L

  def begin(groupId: String): Unit = synchronized {
    measuredGroup = Some(groupId)
    activeJobs.clear()
    measuredStages.clear()
    sawJob = false
    peakExecutionMemory = 0L
    lastEventAt = System.nanoTime()
  }

  override def onJobStart(event: SparkListenerJobStart): Unit = synchronized {
    val eventGroup = Option(event.properties).flatMap(properties => Option(properties.getProperty("spark.jobGroup.id")))
    if (eventGroup.exists(measuredGroup.contains)) {
      activeJobs += event.jobId
      event.stageInfos.foreach(stage => measuredStages += stage.stageId)
      sawJob = true
      lastEventAt = System.nanoTime()
      notifyAll()
    }
  }

  override def onTaskEnd(event: SparkListenerTaskEnd): Unit = synchronized {
    if (measuredStages.contains(event.stageId)) {
      Option(event.taskMetrics).foreach { metrics =>
        peakExecutionMemory = math.max(peakExecutionMemory, metrics.peakExecutionMemory)
      }
      lastEventAt = System.nanoTime()
      notifyAll()
    }
  }

  override def onJobEnd(event: SparkListenerJobEnd): Unit = synchronized {
    if (activeJobs.remove(event.jobId)) {
      lastEventAt = System.nanoTime()
      notifyAll()
    }
  }

  def awaitPeakExecutionMemory(): Long = synchronized {
    val timeoutAt = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
    val quietPeriod = TimeUnit.MILLISECONDS.toNanos(250)

    while (!sawJob || activeJobs.nonEmpty || System.nanoTime() - lastEventAt < quietPeriod) {
      val remaining = timeoutAt - System.nanoTime()
      require(remaining > 0, "Timed out waiting for Spark task metrics")
      val waitMillis = math.max(1L, math.min(50L, TimeUnit.NANOSECONDS.toMillis(remaining)))
      wait(waitMillis)
    }

    measuredGroup = None
    peakExecutionMemory
  }
}
