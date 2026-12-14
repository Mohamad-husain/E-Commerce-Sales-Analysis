import java.io.File
import java.time.LocalDateTime
import java.time.format.{DateTimeFormatter, ResolverStyle}
import java.util.Locale

import org.apache.poi.openxml4j.opc.{OPCPackage, PackageAccess}
import org.apache.poi.util.XMLHelper
import org.apache.poi.xssf.eventusermodel.{ReadOnlySharedStringsTable, XSSFReader, XSSFSheetXMLHandler}
import org.apache.poi.ss.usermodel.{Comment, DataFormatter, DateUtil}
import org.apache.poi.ss.util.CellReference
import org.openxmlformats.schemas.spreadsheetml.x2006.main.WorkbookDocument
import org.xml.sax.{Attributes, InputSource}

import scala.collection.mutable
import scala.util.control.NoStackTrace
import scala.util.Try

final case class RetailTransaction(
    invoiceNo: Option[String],
    stockCode: Option[String],
    description: Option[String],
    quantity: Option[BigDecimal],
    invoiceDate: Option[LocalDateTime],
    unitPrice: Option[BigDecimal],
    customerID: Option[String],
    country: Option[String],
    eventId: Option[String] = None
)

object ExcelReader {
  val DefaultPath = "data/Online Retail.xlsx"
  private val required = Vector("InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate", "UnitPrice", "CustomerID", "Country")
  private val dateFormats = Vector(
    DateTimeFormatter.ISO_LOCAL_DATE_TIME,
    DateTimeFormatter.ofPattern("M/d/uu H:mm", Locale.US).withResolverStyle(ResolverStyle.STRICT),
    DateTimeFormatter.ofPattern("M/d/uu H:mm:ss", Locale.US).withResolverStyle(ResolverStyle.STRICT),
    DateTimeFormatter.ofPattern("M/d/uu h:mm a", Locale.US).withResolverStyle(ResolverStyle.STRICT)
  )

  /** Streams rows from the first worksheet; blank cells become None and rows are not filtered. */
  def foreachRecord(path: String = DefaultPath)(onHeaders: Vector[String] => Unit)(consume: RetailTransaction => Unit): Unit =
    foreachRecordWhile(path)(onHeaders) { transaction =>
      consume(transaction)
      true
    }

  /** Streams worksheet rows and stops early when consume returns false. */
  def foreachRecordWhile(path: String = DefaultPath)(onHeaders: Vector[String] => Unit)(consume: RetailTransaction => Boolean): Unit = {
    val file = new File(path)
    require(file.isFile, s"Excel file not found: ${file.getAbsolutePath}")

    val pkg = OPCPackage.open(file, PackageAccess.READ)
    try {
      val reader = new XSSFReader(pkg)
      val workbook = reader.getWorkbookData
      val use1904Dates = try {
        Option(WorkbookDocument.Factory.parse(workbook).getWorkbook.getWorkbookPr).exists(_.getDate1904)
      } finally workbook.close()
      val sheets = reader.getSheetsData
      require(sheets.hasNext, "The workbook has no worksheets")
      val sheet = sheets.next()
      try {
        val rows = new RowHandler(onHeaders, consume)
        var invoiceDateCell: Option[String] = None
        val formatter = new DataFormatter(Locale.US) {
          override def formatRawCellContents(value: Double, formatIndex: Int, formatCode: String): String = {
            if (invoiceDateCell.isDefined && DateUtil.isADateFormat(formatIndex, formatCode)) {
              // Read the stored date before POI applies locale-specific display formatting.
              val date = Option(DateUtil.getLocalDateTime(value, use1904Dates)).getOrElse {
                throw new IllegalArgumentException(s"Invalid InvoiceDate serial at ${invoiceDateCell.get}: $value")
              }
              date.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME)
            } else {
              super.formatRawCellContents(value, formatIndex, formatCode)
            }
          }
        }
        val handler = new XSSFSheetXMLHandler(
          reader.getStylesTable,
          null,
          new ReadOnlySharedStringsTable(pkg),
          rows,
          formatter,
          false
        ) {
          override def startElement(uri: String, localName: String, name: String, attributes: Attributes): Unit = {
            if (localName == "c") {
              invoiceDateCell = Option(attributes.getValue("r")).filter(rows.isInvoiceDateCell)
            }
            super.startElement(uri, localName, name, attributes)
          }
        }
        val parser = XMLHelper.newXMLReader()
        parser.setContentHandler(handler)
        try parser.parse(new InputSource(sheet))
        catch { case StopReading => () }
      } finally sheet.close()
    } finally pkg.close()
  }

  /** Counts data rows without retaining them; used to report reliable remaining records. */
  def countRecords(path: String = DefaultPath): Long = {
    var count = 0L
    foreachRecordWhile(path)(_ => ()) { _ =>
      count += 1
      true
    }
    count
  }

  private case object StopReading extends RuntimeException with NoStackTrace

  private def nonBlank(value: String): Option[String] = Option(value).filter(_.trim.nonEmpty)

  private def decimal(value: String): Option[BigDecimal] =
    nonBlank(value).map(v => BigDecimal(v.trim.replace(",", "")))

  private def date(value: String, rowNumber: Int): Option[LocalDateTime] = nonBlank(value).map { v =>
    dateFormats.iterator.map(f => Try(LocalDateTime.parse(v.trim, f)).toOption).collectFirst {
      case Some(result) => result
    }.getOrElse(throw new IllegalArgumentException(s"Unsupported InvoiceDate at row $rowNumber: '$v'"))
  }

  private final class RowHandler(onHeaders: Vector[String] => Unit, consume: RetailTransaction => Boolean)
      extends XSSFSheetXMLHandler.SheetContentsHandler {
    private val row = mutable.Map.empty[Int, String]
    private var columns = Map.empty[String, Int]
    private var invoiceDateColumn = ""
    private var readingHeaders = true

    def isInvoiceDateCell(ref: String): Boolean = !readingHeaders && ref.takeWhile(_.isLetter) == invoiceDateColumn

    override def startRow(rowNum: Int): Unit = row.clear()

    override def cell(ref: String, value: String, comment: Comment): Unit =
      row(CellReference.convertColStringToIndex(ref.takeWhile(_.isLetter))) = Option(value).getOrElse("")

    override def endRow(rowNum: Int): Unit = {
      if (readingHeaders) {
        val headers = (0 to row.keysIterator.maxOption.getOrElse(-1)).map(row.getOrElse(_, "")).toVector
        columns = headers.zipWithIndex.map { case (name, index) => name.trim.toLowerCase(Locale.ROOT) -> index }.toMap
        val missing = required.filterNot(name => columns.contains(name.toLowerCase(Locale.ROOT)))
        require(missing.isEmpty, s"Missing required Excel columns: ${missing.mkString(", ")}")
        invoiceDateColumn = CellReference.convertNumToColString(columns("invoicedate"))
        onHeaders(headers)
        readingHeaders = false
      } else {
        def value(name: String): String = row.getOrElse(columns(name.toLowerCase(Locale.ROOT)), "")
        val continue = consume(RetailTransaction(
          nonBlank(value("InvoiceNo")), nonBlank(value("StockCode")), nonBlank(value("Description")),
          decimal(value("Quantity")), date(value("InvoiceDate"), rowNum + 1), decimal(value("UnitPrice")),
          nonBlank(value("CustomerID")), nonBlank(value("Country")),
          Some(s"uci-online-retail-v1:${rowNum + 1}")
        ))
        if (!continue) throw StopReading
      }
    }

    override def headerFooter(text: String, isHeader: Boolean, tagName: String): Unit = ()
  }
}
