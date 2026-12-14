object ExcelReaderTest {
  def main(args: Array[String]): Unit = {
    val path = args.headOption.getOrElse(ExcelReader.DefaultPath)
    var totalRecords = 0L
    var missingCustomerIds = 0L
    var cancelledInvoices = 0L
    var negativeQuantityLines = 0L
    var negativeQuantityCancelledInvoices = 0L
    var negativeQuantityNonCancelledInvoices = 0L
    var nonCancelledNegativeQuantityPositivePrice = 0L
    var nonCancelledNegativeQuantityInvalidPrice = 0L
    var cancellationExample: Option[String] = None
    var headers = Vector.empty[String]

    ExcelReader.foreachRecord(path)(names => headers = names) { record =>
      totalRecords += 1
      if (record.customerID.isEmpty) missingCustomerIds += 1
      record.invoiceNo.filter(_.startsWith("C")).foreach { invoice =>
        cancelledInvoices += 1
        if (cancellationExample.isEmpty) cancellationExample = Some(invoice)
      }
      if (record.quantity.exists(_ < 0)) {
        negativeQuantityLines += 1
        if (record.invoiceNo.exists(_.startsWith("C"))) negativeQuantityCancelledInvoices += 1
        else {
          negativeQuantityNonCancelledInvoices += 1
          if (record.unitPrice.exists(_ > 0)) nonCancelledNegativeQuantityPositivePrice += 1
          else nonCancelledNegativeQuantityInvalidPrice += 1
        }
      }
      if (totalRecords <= 5) println(s"Record $totalRecords: $record")
    }

    println(s"Columns: ${headers.mkString(", ")}")
    println(s"Total records: $totalRecords")
    println(s"Records with missing CustomerID: $missingCustomerIds")
    println(s"Cancelled invoice records retained: $cancelledInvoices")
    println(s"Negative-quantity rows: $negativeQuantityLines (cancelled invoice: $negativeQuantityCancelledInvoices; other invoice: $negativeQuantityNonCancelledInvoices)")
    println(s"Other negative-quantity rows with positive price: $nonCancelledNegativeQuantityPositivePrice; with invalid/missing price: $nonCancelledNegativeQuantityInvalidPrice")
    println(s"Cancelled invoice example: ${cancellationExample.getOrElse("<none>")}")

    require(totalRecords > 0, "No records were read")
    require(cancelledInvoices > 0, "No cancelled invoices were found")
  }
}
