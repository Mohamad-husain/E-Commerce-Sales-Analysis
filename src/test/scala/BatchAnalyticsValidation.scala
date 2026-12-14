import org.apache.spark.sql.SparkSession

object BatchAnalyticsValidation {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Validate persisted daily sales analytics")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()
    try {
      spark.sparkContext.setLogLevel("WARN")
      val report = BatchAnalytics.validateStoredTotals(spark,
        sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017"),
        sys.env.getOrElse("MONGODB_DB", "retail"),
        "hourly_sales", "daily_analytics")
      println(report.render)
      require(report.mismatchingRecords == 0 && report.missingRecords == 0 && report.duplicateRecords == 0 &&
        BigDecimal(report.totalAbsoluteDifference) == BigDecimal(0), "Persisted daily totals do not match hourly totals")
    } finally spark.stop()
  }
}
