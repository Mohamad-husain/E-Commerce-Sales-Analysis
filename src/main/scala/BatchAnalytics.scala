import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, sum, to_date}

object BatchAnalytics {
  def addDailyTotals(hourlySales: DataFrame): DataFrame = {
    // Extract the calendar date for each hourly row.
    val hourlyWithDate = hourlySales.withColumn("Date", to_date(col("WindowStart")))

    // Sum hourly sales for each country and date.
    val dailyTotals = hourlyWithDate
      .groupBy(col("Country"), col("Date"))
      .agg(sum(col("HourlyTotalSales")).as("DailyTotalSales"))

    // Keep the hourly columns and attach the matching daily total.
    hourlyWithDate.join(dailyTotals, Seq("Country", "Date"))
  }
}
