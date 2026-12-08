import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.{DecimalType, StringType}

object RetailCleaningTest {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder()
      .appName("Retail Data Cleaning Checks")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    try {
      spark.sparkContext.setLogLevel("WARN")
      import spark.implicits._

      val duplicate = sale("duplicate")
      val rows = Seq(
        sale(" 1001 ", quantity = "1.2345", unitPrice = "0.6789", customerId = "\" 00042 \""),
        sale("C001"),
        sale(" c002 "),
        sale("negative-quantity", quantity = "-1"),
        sale("zero-quantity", quantity = "0"),
        sale("null-quantity", quantity = "null"),
        sale("negative-price", unitPrice = "-1"),
        sale("zero-price", unitPrice = "0"),
        sale("null-price", unitPrice = "null"),
        sale("null-customer", customerId = "null"),
        sale("empty-customer", customerId = "\"\""),
        sale("blank-customer", customerId = "\"   \""),
        sale("missing-customer").replace(",\"CustomerID\":\"00007\"", ""),
        sale("blank-country", country = "   "),
        sale("blank-date", invoiceDate = ""),
        sale("   "),
        sale("null-invoice").replace("\"InvoiceNo\":\"null-invoice\"", "\"InvoiceNo\":null"),
        sale("missing-country").replace(",\"Country\":\" United Kingdom \"", ""),
        sale("missing-date").replace(",\"InvoiceDate\":\" 2010-12-01T08:26:00 \"", ""),
        sale("null-description", description = "null"),
        sale("empty-description", description = "\"\""),
        "{not json",
        sale("truncated").dropRight(1),
        sale("trailing") + " garbage",
        sale("two-documents") + "{}",
        sale("early-array-end") + ",null] {}",
        sale("single-quotes").replace('"', '\''),
        duplicate,
        duplicate
      ).toDF("json")

      val parsed = RetailStreaming.parseTransactions(rows)
      val clean = RetailStreaming.cleanTransactions(parsed)
      val result = clean.collect().toSeq
      val invoiceNumbers = result.map(_.getAs[String]("InvoiceNo")).sorted
      val expected = Seq("1001", "null-customer", "empty-customer", "blank-customer",
        "missing-customer", "null-description", "empty-description", "duplicate", "duplicate")
      require(invoiceNumbers == expected.sorted, s"Unexpected invoices: ${invoiceNumbers.mkString(", ")}")
      require(clean.columns.toSeq == parsed.columns.toSeq :+ "TotalSales", "The original eight columns must be retained")
      require(clean.schema("CustomerID").dataType == StringType, "CustomerID must remain a string")
      require(clean.schema("InvoiceDate").dataType == StringType, "InvoiceDate must remain a string")
      require(clean.schema("TotalSales").dataType == DecimalType(37, 8), "Unexpected TotalSales precision")

      val byInvoice = result.map(row => row.getAs[String]("InvoiceNo") -> row).toMap
      val trimmed = byInvoice("1001")
      require(trimmed.getAs[String]("CustomerID") == "00042", "CustomerID trim or leading zeros failed")
      require(trimmed.getAs[String]("Country") == "United Kingdom", "Country trim failed")
      require(trimmed.getAs[String]("InvoiceDate") == "2010-12-01T08:26:00", "InvoiceDate trim failed")
      require(trimmed.getAs[java.math.BigDecimal]("TotalSales").toPlainString == "0.83810205", "Incorrect decimal product")
      Seq("null-customer", "empty-customer", "blank-customer", "missing-customer").foreach { invoice =>
        require(byInvoice(invoice).getAs[String]("CustomerID") == null, s"Expected null CustomerID: $invoice")
      }
      require(byInvoice("null-description").getAs[String]("Description") == null)
      require(byInvoice("empty-description").getAs[String]("Description") == "")
      require(result.filter(_.getAs[String]("InvoiceNo") == "duplicate").distinct.size == 1,
        "Both copies must have identical values")
      result.foreach { row =>
        val expectedTotal = row.getAs[java.math.BigDecimal]("Quantity")
          .multiply(row.getAs[java.math.BigDecimal]("UnitPrice"))
        require(row.getAs[java.math.BigDecimal]("TotalSales").compareTo(expectedTotal) == 0)
      }

      parsed.printSchema()
      clean.printSchema()
      clean.filter($"InvoiceNo" === "1001").show(truncate = false)
      val before = rows.count()
      println(s"Retail cleaning checks passed: $before input, ${result.size} kept, ${before - result.size} excluded")
    } finally {
      spark.stop()
    }
  }

  private def sale(
      invoice: String,
      quantity: String = "2",
      unitPrice: String = "1.25",
      customerId: String = "\"00007\"",
      country: String = " United Kingdom ",
      invoiceDate: String = " 2010-12-01T08:26:00 ",
      description: String = "\"Example\""
  ): String =
    s"""{"InvoiceNo":"$invoice","StockCode":"A1","Description":$description,"Quantity":$quantity,"InvoiceDate":"$invoiceDate","UnitPrice":$unitPrice,"CustomerID":$customerId,"Country":"$country"}"""
}
