# Kafka–Spark Integration Contract

This document records the current Producer and Kafka configuration for the future Spark Structured Streaming work. It does not implement or start a Spark streaming query.

## Kafka configuration

| Setting | Current value |
| --- | --- |
| Kafka image | `apache/kafka:4.4.0`, one combined KRaft broker/controller |
| Topic | `retail-transactions` |
| Partitions | 1 |
| Replication factor | 1 |
| Spark/Scala application on Windows host | `localhost:9092` |
| Client in the same Docker Compose network | `kafka:29092` |
| Security protocol | PLAINTEXT (local development) |
| Kafka data | Named volume `kafka_data` |

The Docker Compose file publishes port `9092` to the host and advertises `localhost:9092` to host clients. It separately advertises `kafka:29092` for clients on the Compose network. There is no Spark container in the current Compose file; a future Spark container would need to join that same network to use `kafka:29092`.

The topic initialization service creates the topic with one partition and replication factor one, using `--if-not-exists`. The Producer sends records with `acks=all` and idempotence enabled. It does not set a Kafka message key, so the key is null; the JSON is the string value. No SASL or TLS authentication is configured.

## Message JSON contract

The Producer emits one compact JSON object per Kafka record. It uses Jackson and sends it as a string. Missing optional Excel values become JSON `null`; missing `Description` also becomes `null`, rather than an empty string or the text `"null"`.

| JSON field | JSON type | Nullable | Source representation |
| --- | --- | --- | --- |
| `InvoiceNo` | string | Yes | `Option[String]` |
| `StockCode` | string | Yes | `Option[String]` |
| `Description` | string | Yes | `Option[String]`; blank source cell becomes JSON null |
| `Quantity` | number | Yes | `Option[BigDecimal]`; emitted as a JSON number without conversion to floating point |
| `InvoiceDate` | string | Yes | `Option[LocalDateTime]`, formatted with ISO local date-time |
| `UnitPrice` | number | Yes | `Option[BigDecimal]`; emitted as a JSON number without conversion to floating point |
| `CustomerID` | string | Yes | `Option[String]`; blank source cell becomes JSON null |
| `Country` | string | Yes | `Option[String]` |

`InvoiceDate` follows ISO 8601 local date-time format, for example `2010-12-01T08:26:00`. The Excel value has no timezone or UTC offset, and the Producer does not add one. Invoice numbers beginning with `C` are sent like other invoice numbers; the Producer does not filter rows.

Example copied from a Kafka message received during the 100-record test:

```json
{"InvoiceNo":"536365","StockCode":"85123A","Description":"WHITE HANGING HEART T-LIGHT HOLDER","Quantity":6,"InvoiceDate":"2010-12-01T08:26:00","UnitPrice":2.55,"CustomerID":"17850","Country":"United Kingdom"}
```

## How records move through the pipeline

1. `ExcelReader.foreachRecord` opens the first worksheet of `data/Online Retail.xlsx` with POI's SAX event reader and passes each row to its callback as a `RetailTransaction`. It does not filter invoice rows.
2. `Producer` receives each `RetailTransaction`, writes the eight fields above to a Jackson JSON object, and calls `KafkaProducer.send` once per record.
3. The Producer uses `StringSerializer`, `localhost:9092`, and topic `retail-transactions`. Its default target rate is 100 records per second. Its arguments are `[recordsPerSecond] [maxRecords] [excelPath]`.
4. A future Spark application can use the Spark Structured Streaming Kafka source, cast Kafka's binary `value` column to a string, and parse that string with `from_json` and a schema matching this contract. The current project does not yet contain a Spark streaming query or that parsing schema.

For Scala 2.13 and Spark 4.2.0, Spark's Kafka source integration requires `org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0`. That dependency is not currently in `build.sbt`; it must be added in a later implementation stage before running Spark Structured Streaming. The example below is illustrative only until that dependency and a schema are added:

```scala
val kafkaRows = spark.readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "localhost:9092")
  .option("subscribe", "retail-transactions")
  .option("startingOffsets", "latest")
  .load()

val jsonStrings = kafkaRows.selectExpr("CAST(value AS STRING) AS json")
```

When Spark itself runs in a container attached to this Compose network, use `kafka:29092` for `kafka.bootstrap.servers` instead of `localhost:9092`.

## Starting offsets and the 100 test messages

Spark's `startingOffsets` controls where a **new** streaming query begins ([Spark 4.2.0 Kafka integration guide](https://spark.apache.org/docs/4.2.0/structured-streaming-kafka-integration.html)):

- `earliest` starts from the earliest offsets still available in each subscribed partition. On a new query with no checkpoint, that includes the existing 100 test messages.
- `latest` starts at the end offset when the new query starts. It skips messages already in the topic at that point and reads messages appended afterward. This setting is for streaming queries; Spark's default for streaming is `latest`.
- On restart with the same streaming checkpoint, Spark resumes from offsets saved in the checkpoint. `startingOffsets` does not override that checkpoint position.

The last successful Producer test started with an empty topic, sent 100 records, and verified end offset `100` for partition `0`; the existing test messages occupy offsets `0` through `99`. A fresh query using `earliest` would therefore process those records and could count them in sales results. A fresh query using `latest` would start at offset `100` and leave those test records unread.

**Recommendation:** for the first live Spark query when the goal is to process only new messages, use `startingOffsets = latest` and a new checkpoint location. Keep the test messages in Kafka. If a future query must replay this topic while excluding only the known test sample, use an explicit starting offset of `100` for partition `0` on a new query; an existing checkpoint takes precedence. The current JSON has no test marker, so Spark cannot distinguish these records by payload alone.

## Commands

Run these commands from the project root in PowerShell.

Start Kafka:

```powershell
docker compose up -d
docker compose ps
```

Check the topic and its partition configuration:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic retail-transactions
```

Run the bounded test configuration (100 records at 100 records/second):

```powershell
sbt "runMain Producer 100 100"
```

Read the first 100 messages from the topic, including the existing test records:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic retail-transactions --from-beginning --max-messages 100
```

Stop Kafka while retaining the named data volume:

```powershell
docker compose down
```

Omitting `maxRecords` from the Producer command allows it to send the full Excel file. That full run has not been performed as part of this integration documentation stage.
