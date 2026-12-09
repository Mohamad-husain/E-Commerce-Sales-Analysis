import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, sum, to_date}

object BatchAnalytics {
  def main(args: Array[String]): Unit = {
    // Change these values to use another MongoDB source.
    val mongoUri = "mongodb://localhost:27017"
    val database = "retail"
    val collection = "hourly_sales"

    val spark = SparkSession.builder()
      .appName("Retail Daily Analytics")
      .master("local[2]")
      .config("spark.mongodb.read.connection.uri", mongoUri)
      .config("spark.mongodb.read.database", database)
      .config("spark.mongodb.read.collection", collection)
      .getOrCreate()

    try {
      // Read hourly sales and display the daily totals.
      val hourlySales = spark.read.format("mongodb").load()
      addDailyTotals(hourlySales).show(truncate = false)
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
