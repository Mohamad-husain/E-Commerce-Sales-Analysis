import org.apache.spark.sql.{DataFrame, SparkSession}
import com.mongodb.client.MongoClients
import com.mongodb.client.model.{IndexOptions, Indexes}
import org.bson.Document
import org.apache.spark.sql.functions.{abs, col, count, date_format, lit, sum, to_date, when}
import org.apache.spark.sql.types.{DecimalType, LongType, StringType, StructField, StructType, TimestampType}

object BatchAnalytics {
  private val hourlySalesSchema = StructType(Seq(
    StructField("WindowStart", TimestampType, nullable = true),
    StructField("WindowEnd", TimestampType, nullable = true),
    StructField("Country", StringType, nullable = true),
    StructField("HourlyTotalSales", DecimalType(38, 8), nullable = true),
    StructField("HourlyReturnAmount", DecimalType(34, 8), nullable = true),
    StructField("ReturnCount", LongType, nullable = true),
    StructField("TransactionCount", LongType, nullable = true),
    StructField("EstimatedCustomers", LongType, nullable = true)
  ))

  def main(args: Array[String]): Unit = {
    // Change these values to use another MongoDB source.
    val mongoUri = sys.env.getOrElse("MONGODB_URI", "mongodb://localhost:27017")
    val database = sys.env.getOrElse("MONGODB_DB", "retail")
    val collection = "hourly_sales"

    val spark = SparkSession.builder()
      .appName("Retail Daily Analytics")
      .master("local[2]")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.mongodb.read.connection.uri", mongoUri)
      .config("spark.mongodb.read.database", database)
      .config("spark.mongodb.read.collection", collection)
      .config("spark.mongodb.write.connection.uri", mongoUri)
      .getOrCreate()

    try {
      // Read hourly sales and display the daily totals.
      val hourlySales = spark.read.schema(hourlySalesSchema).format("mongodb").load()
      val results = addDailyTotals(hourlySales)
      results.show(truncate = false)

      // Rebuild this collection with string dates to replace the old BSON dates.
      val mongo = MongoClients.create(mongoUri)
      try {
        val daily = mongo.getDatabase(database).getCollection("daily_analytics")
        daily.createIndex(Indexes.ascending("Country", "Date"),
          new IndexOptions().unique(true).name("uniq_country_date"))
        daily.deleteMany(new Document())
      } finally mongo.close()

      results.select(
        col("Country"),
        date_format(col("Date"), "yyyy-MM-dd").as("Date"),
        col("DailyTotalSales"), col("DailyReturnAmount"), col("DailyReturnCount")
      )
        .dropDuplicates("Country", "Date")
        .write
        .format("mongodb")
        .mode("append")
        .option("database", database)
        .option("collection", "daily_analytics")
        .option("operationType", "replace")
        .option("idFieldList", "Country,Date")
        .option("upsertDocument", "true")
        .save()

      val validation = validateStoredTotals(spark, mongoUri, database, collection, "daily_analytics")
      println(validation.render)
      require(validation.mismatchingRecords == 0 && validation.missingRecords == 0 &&
        validation.duplicateRecords == 0 && BigDecimal(validation.totalAbsoluteDifference) == BigDecimal(0),
        "Daily analytics validation failed")
    } finally {
      spark.stop()
    }
  }

  def addDailyTotals(hourlySales: DataFrame): DataFrame = {
    val hourlyWithDate = hourlySales.withColumn("Date", to_date(col("WindowStart")))
    val dailyTotals = hourlyWithDate
      .groupBy(col("Country"), col("Date"))
      .agg(sum(col("HourlyTotalSales")).as("DailyTotalSales"),
        sum(col("HourlyReturnAmount")).cast(DecimalType(34, 8)).as("DailyReturnAmount"),
        sum(col("ReturnCount")).as("DailyReturnCount"))
    hourlyWithDate.join(dailyTotals, Seq("Country", "Date"))
  }

  /** Verify persisted country/date totals against a fresh aggregation of persisted hourly rows. */
  def validateStoredTotals(
      spark: SparkSession,
      mongoUri: String,
      database: String,
      hourlyCollection: String,
      dailyCollection: String
  ): DailyValidationReport = {
    val hourly = spark.read
      .option("connection.uri", mongoUri)
      .option("database", database)
      .option("collection", hourlyCollection)
      .schema(hourlySalesSchema)
      .format("mongodb").load()
    val dailySchema = StructType(Seq(
      StructField("Country", StringType, nullable = true),
      StructField("Date", StringType, nullable = true),
      StructField("DailyTotalSales", DecimalType(34, 8), nullable = true)
    ))
    val daily = spark.read
      .option("connection.uri", mongoUri)
      .option("database", database)
      .option("collection", dailyCollection)
      .schema(dailySchema)
      .format("mongodb").load()

    val hourlyKeys = Seq("WindowStart", "WindowEnd", "Country")
    val duplicateHourly = hourly.groupBy(hourlyKeys.map(col): _*).count().filter(col("count") > 1).count()
    val expected = hourly.withColumn("Date", to_date(col("WindowStart")))
      .groupBy("Country", "Date")
      .agg(sum(col("HourlyTotalSales")).as("ExpectedSales"))
    val dailyWithDate = daily.withColumn("ParsedDate", to_date(col("Date"), "yyyy-MM-dd"))
    val duplicateDailyRows = dailyWithDate.groupBy(col("Country"), col("ParsedDate"))
      .count().filter(col("count") > 1).agg(sum(col("count") - lit(1))).head().get(0)
    val duplicateDaily = Option(duplicateDailyRows).map(_.toString.toLong).getOrElse(0L)
    val actual = dailyWithDate.groupBy(col("Country"), col("ParsedDate").as("Date"))
      .agg(sum(col("DailyTotalSales")).as("ActualSales"))

    val compared = expected.join(actual, Seq("Country", "Date"), "full_outer")
      .withColumn("Difference", abs(col("ExpectedSales") - col("ActualSales")))
    val missing = compared.filter(col("ExpectedSales").isNotNull && col("ActualSales").isNull).count()
    val mismatch = compared.filter(
      col("ExpectedSales").isNull || col("ActualSales").isNull || col("ExpectedSales") =!= col("ActualSales")
    ).count()
    val totalDifference = compared.agg(sum(when(col("ExpectedSales").isNotNull && col("ActualSales").isNotNull,
      col("Difference")).otherwise(lit(0).cast(DecimalType(38, 8)))).as("TotalDifference")).head().getDecimal(0)
    val combinations = compared.count()
    val countries = hourly.select("Country").distinct().count()

    DailyValidationReport(countries, combinations, combinations - mismatch, mismatch,
      missing, duplicateHourly + duplicateDaily, Option(totalDifference).map(_.toPlainString).getOrElse("0.00000000"))
  }
}

final case class DailyValidationReport(
    countriesChecked: Long,
    combinationsChecked: Long,
    matchingRecords: Long,
    mismatchingRecords: Long,
    missingRecords: Long,
    duplicateRecords: Long,
    totalAbsoluteDifference: String
) {
  def render: String =
    s"Daily analytics validation: countries=$countriesChecked, combinations=$combinationsChecked, " +
      s"matching=$matchingRecords, mismatching=$mismatchingRecords, missing=$missingRecords, " +
      s"duplicates=$duplicateRecords, totalAbsoluteDifference=$totalAbsoluteDifference"
}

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
