import java.time.LocalDateTime

import com.fasterxml.jackson.databind.{DeserializationFeature, ObjectMapper}

object ProducerJsonTest {
  def main(args: Array[String]): Unit = {
    val source = RetailTransaction(
      Some("C123"), Some("A1"), None, Some(BigDecimal("2.50000000000000000000001")),
      Some(LocalDateTime.of(2020, 1, 2, 3, 4, 5)), Some(BigDecimal("0.125")), None, Some("UK"), Some("test-row-1")
    )
    val mapper = new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
    val json = mapper.readTree(Producer.toJson(source))
    val fields = Seq("InvoiceNo", "StockCode", "Description", "Quantity", "InvoiceDate", "UnitPrice", "CustomerID", "Country", "EventId")

    require(fields.forall(json.has), "A required JSON field is missing")
    require(json.get("Description").isNull && json.get("CustomerID").isNull, "Blank optional text must be JSON null")
    require(json.get("Quantity").isNumber && json.get("UnitPrice").isNumber, "Numeric fields must remain JSON numbers")
    require(json.get("Quantity").decimalValue().compareTo(new java.math.BigDecimal("2.50000000000000000000001")) == 0, "Quantity precision changed")
    require(LocalDateTime.parse(json.get("InvoiceDate").asText()) == source.invoiceDate.get, "InvoiceDate is not ISO local date-time")

    println("Producer JSON serialization checks passed")
    println(json.toPrettyString)
  }
}
