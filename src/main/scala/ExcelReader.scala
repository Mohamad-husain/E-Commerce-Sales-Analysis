import java.io.File
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.util.Locale

import org.apache.poi.openxml4j.opc.{OPCPackage, PackageAccess}
import org.apache.poi.util.XMLHelper
import org.apache.poi.xssf.eventusermodel.{ReadOnlySharedStringsTable, XSSFReader, XSSFSheetXMLHandler}
import org.apache.poi.ss.usermodel.{Comment, DataFormatter}
import org.apache.poi.ss.util.CellReference
import org.xml.sax.InputSource

import scala.collection.mutable
import scala.util.Try

final case class RetailTransaction(
    invoiceNo: Option[String],
    stockCode: Option[String],
    description: Option[String],
    quantity: Option[BigDecimal],
    invoiceDate: Option[LocalDateTime],
    unitPrice: Option[BigDecimal],
    customerID: Option[String],
    country: Option[String]
)

object ExcelReader {
  val DefaultPath = "data/Online Retail.xlsx"
  private val required = Vector("InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate", "UnitPrice", "CustomerID", "Country")
  private val dateFormats = Vector(
    DateTimeFormatter.ofPattern("M/d/yy H:mm", Locale.US),
    DateTimeFormatter.ofPattern("M/d/yy H:mm:ss", Locale.US),
    DateTimeFormatter.ofPattern("M/d/yy h:mm a", Locale.US),
    DateTimeFormatter.ISO_LOCAL_DATE_TIME
  )

  /** Streams rows from the first worksheet; blank cells become None and rows are not filtered. */
  def foreachRecord(path: String = DefaultPath)(onHeaders: Vector[String] => Unit)(consume: RetailTransaction => Unit): Unit = {
    val file = new File(path)
    require(file.isFile, s"Excel file not found: ${file.getAbsolutePath}")

    val pkg = OPCPackage.open(file, PackageAccess.READ)
    try {
      val reader = new XSSFReader(pkg)
      val sheets = reader.getSheetsData
      require(sheets.hasNext, "The workbook has no worksheets")
      val sheet = sheets.next()
      try {
        val handler = new XSSFSheetXMLHandler(
          reader.getStylesTable,
          null,
          new ReadOnlySharedStringsTable(pkg),
          new RowHandler(onHeaders, consume),
          new DataFormatter(Locale.US),
          false
        )
        val parser = XMLHelper.newXMLReader()
        parser.setContentHandler(handler)
        parser.parse(new InputSource(sheet))
      } finally sheet.close()
    } finally pkg.close()
  }

  private def nonBlank(value: String): Option[String] = Option(value).filter(_.trim.nonEmpty)

  private def decimal(value: String): Option[BigDecimal] =
    nonBlank(value).map(v => BigDecimal(v.trim.replace(",", "")))

  private def date(value: String): Option[LocalDateTime] = nonBlank(value).map { v =>
    dateFormats.iterator.map(f => Try(LocalDateTime.parse(v.trim, f)).toOption).collectFirst {
      case Some(result) => result
    }.getOrElse(throw new IllegalArgumentException(s"Unsupported InvoiceDate value: '$v'"))
  }

  private final class RowHandler(onHeaders: Vector[String] => Unit, consume: RetailTransaction => Unit)
      extends XSSFSheetXMLHandler.SheetContentsHandler {
    private val row = mutable.Map.empty[Int, String]
    private var columns = Map.empty[String, Int]
    private var readingHeaders = true

    override def startRow(rowNum: Int): Unit = row.clear()

    override def cell(ref: String, value: String, comment: Comment): Unit =
      row(CellReference.convertColStringToIndex(ref.takeWhile(_.isLetter))) = Option(value).getOrElse("")

    override def endRow(rowNum: Int): Unit = {
      if (readingHeaders) {
        val headers = (0 to row.keysIterator.maxOption.getOrElse(-1)).map(row.getOrElse(_, "")).toVector
        columns = headers.zipWithIndex.map { case (name, index) => name.trim.toLowerCase(Locale.ROOT) -> index }.toMap
        val missing = required.filterNot(name => columns.contains(name.toLowerCase(Locale.ROOT)))
        require(missing.isEmpty, s"Missing required Excel columns: ${missing.mkString(", ")}")
        onHeaders(headers)
        readingHeaders = false
      } else {
        def value(name: String): String = row.getOrElse(columns(name.toLowerCase(Locale.ROOT)), "")
        consume(RetailTransaction(
          nonBlank(value("InvoiceNo")), nonBlank(value("StockCode")), nonBlank(value("Description")),
          decimal(value("Quantity")), date(value("InvoiceDate")), decimal(value("UnitPrice")),
          nonBlank(value("CustomerID")), nonBlank(value("Country"))
        ))
      }
    }

    override def headerFooter(text: String, isHeader: Boolean, tagName: String): Unit = ()
  }
}
