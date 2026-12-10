import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, date_format, sum, to_date}
import org.apache.spark.sql.types.{DecimalType, LongType, StringType, StructField, StructType, TimestampType}

object BatchAnalytics {
  private val hourlySalesSchema = StructType(Seq(
    StructField("WindowStart", TimestampType, nullable = true),
    StructField("WindowEnd", TimestampType, nullable = true),
    StructField("Country", StringType, nullable = true),
    StructField("HourlyTotalSales", DecimalType(38, 8), nullable = true),
    StructField("TransactionCount", LongType, nullable = true),
    StructField("EstimatedCustomers", LongType, nullable = true)
  ))

  def main(args: Array[String]): Unit = {
    // Change these values to use another MongoDB source.
    val mongoUri = "mongodb://localhost:27017"
    val database = "retail"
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
      results.select(
        col("Country"),
        date_format(col("Date"), "yyyy-MM-dd").as("Date"),
        col("DailyTotalSales")
      )
        .dropDuplicates("Country", "Date")
        .write
        .format("mongodb")
        .mode("overwrite")
        .option("database", database)
        .option("collection", "daily_analytics")
        .option("operationType", "replace")
        .option("idFieldList", "Country,Date")
        .option("upsertDocument", "true")
        .save()
    } finally {
      spark.stop()
    }
  }

  def addDailyTotals(hourlySales: DataFrame): DataFrame = {
    val hourlyWithDate = hourlySales.withColumn("Date", to_date(col("WindowStart")))
    val dailyTotals = hourlyWithDate
      .groupBy(col("Country"), col("Date"))
      .agg(sum(col("HourlyTotalSales")).as("DailyTotalSales"))
    hourlyWithDate.join(dailyTotals, Seq("Country", "Date"))
  }
}
