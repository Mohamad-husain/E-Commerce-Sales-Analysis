import java.sql.Timestamp
import java.time.Instant

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions.{col, date_format}
import org.apache.spark.sql.types.{DecimalType, TimestampType}

object RetailEventTimeTest {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Retail Event Time Checks")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.session.timeZone", "UTC")
      .getOrCreate()

    try {
      spark.sparkContext.setLogLevel("WARN")
      import spark.implicits._

      val validDates = Seq(
        ("first-sale", "2010-12-01T08:26:00", "2010-12-01T08:26:00Z"),
        ("with-seconds", "2011-03-27T01:30:47", "2011-03-27T01:30:47Z"),
        ("with-fraction", "2011-12-09T12:50:35.125", "2011-12-09T12:50:35.125Z"),
        ("with-nanoseconds", "2011-12-09T12:50:35.123456789", "2011-12-09T12:50:35.123456Z"),
        ("minute-precision", "2010-12-01T08:26", "2010-12-01T08:26:00Z")
      )
      val badDates = Seq(
        sale("invalid", Some("invalid")),
        sale("impossible", Some("2011-02-30T08:26:00")),
        sale("blank", Some("   ")),
        sale("missing", None)
      )
      val cleaningCases = Seq(
        sale(" c001 ", Some("2010-12-01T08:26:00")),
        sale("zero-quantity", Some("2010-12-01T08:26:00"), quantity = "0"),
        sale("blank-country", Some("2010-12-01T08:26:00"), country = " ")
      )

      val parsed = RetailStreaming.parseTransactions(
        (validDates.map { case (invoice, date, _) => sale(invoice, Some(date)) } ++
          badDates ++ cleaningCases).toDF("json")
      )
      val invalidDates = parsed.filter(col("InvoiceNo").isin("invalid", "impossible", "blank", "missing"))
      require(invalidDates.count() == 4 && RetailStreaming.withEventTime(invalidDates).count() == 0,
        "EventTime must reject invalid, impossible, blank, and null dates")

      val cleanSales = RetailStreaming.cleanTransactions(parsed)
      val withEventTime = RetailStreaming.withEventTime(cleanSales)
      require(withEventTime.columns.toSeq == cleanSales.columns.toSeq :+ "EventTime")
      require(withEventTime.schema("EventTime").dataType == TimestampType)
      require(withEventTime.schema("TotalSales").dataType == DecimalType(37, 8))

      val rows = withEventTime.collect().map(row => row.getAs[String]("InvoiceNo") -> row).toMap
      require(rows.keySet == validDates.map(_._1).toSet, "Unexpected retained invoices")
      validDates.foreach { case (invoice, original, expectedUtc) =>
        val row = rows(invoice)
        require(row.getAs[String]("InvoiceDate") == original, s"Source date changed for $invoice")
        require(row.getAs[Timestamp]("EventTime").toInstant == Instant.parse(expectedUtc),
          s"Unexpected EventTime for $invoice")
        require(row.getAs[java.math.BigDecimal]("TotalSales").toPlainString == "0.83810205")
        require(row.getAs[String]("CustomerID") == "00042")
      }
      val displayedTime = withEventTime.filter(col("InvoiceNo") === "with-seconds")
        .select(date_format(col("EventTime"), "yyyy-MM-dd HH:mm:ss")).head().getString(0)
      require(displayedTime == "2011-03-27 01:30:47", "The session must display the source clock time")

      val beforeConversion = cleanSales.count()
      require(beforeConversion == 7, "Unexpected record count after cleaning")
      cleanSales.printSchema()
      withEventTime.printSchema()
      withEventTime.select("InvoiceNo", "InvoiceDate", "EventTime", "TotalSales")
        .orderBy("InvoiceNo").show(truncate = false)
      println(s"Retail EventTime checks passed: $beforeConversion before conversion, ${rows.size} kept, " +
        s"${beforeConversion - rows.size} invalid dates excluded after cleaning")
    } finally {
      spark.stop()
    }
  }

  private def sale(invoice: String, date: Option[String], quantity: String = "1.2345",
      country: String = " United Kingdom "): String = {
    val invoiceDate = date.map(value => s"\"$value\"").getOrElse("null")
    s"""{"InvoiceNo":"$invoice","StockCode":"A1","Description":null,"Quantity":$quantity,"InvoiceDate":$invoiceDate,"UnitPrice":0.6789,"CustomerID":" 00042 ","Country":"$country","EventId":"$invoice"}"""
  }
}
