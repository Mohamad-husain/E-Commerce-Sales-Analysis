# Kafka and Spark Structured Streaming

## Architecture Overview

```text
Excel → ExcelReader → Producer → Kafka → Spark Structured Streaming
     → JSON parsing → cleaning → TotalSales → EventTime
     → watermark → hourly windows by country → console
```

`ExcelReader` streams the first worksheet of `data/Online Retail.xlsx` in worksheet order. It keeps optional values and uses the workbook's date system when converting Excel date cells. `Producer` serializes each record as one JSON message with no Kafka key. It uses `acks=all` and enables producer idempotence. Running a new producer replay can publish the same source rows again.

Spark reads Kafka's binary `value` as text. `RetailStreaming` applies the same parsing, cleaning, timestamp conversion, and aggregation functions exercised by the local tests.

## Kafka Configuration

| Setting | Current value |
| --- | --- |
| Broker | Official `apache/kafka:4.4.0` Docker image, one KRaft broker/controller |
| Topic | `retail-transactions`, one partition, replication factor one |
| Windows host bootstrap server | `localhost:9092` |
| Compose network bootstrap server | `kafka:29092` |
| Protocol | PLAINTEXT for local development |
| Kafka data | Named Compose volume `kafka_data` |
| Streaming connector | `org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0` |

The initialization service creates the topic if it is missing. Kafka data persists in the named volume. The current Compose project runs Kafka locally, and the Spark commands below run on Windows.

## Data Schema

All eight fields are nullable in the JSON parser. Missing Excel fields are represented as JSON `null`. `Quantity` and `UnitPrice` are JSON numbers serialized from `BigDecimal`.

| Field | JSON type | Spark type after parsing |
| --- | --- | --- |
| `InvoiceNo` | string | `string` |
| `StockCode` | string | `string` |
| `Description` | string | `string` |
| `Quantity` | number | `decimal(18,4)` |
| `InvoiceDate` | string | `string` |
| `UnitPrice` | number | `decimal(18,4)` |
| `CustomerID` | string | `string` |
| `Country` | string | `string` |

## Data Cleaning Rules

- Reject malformed JSON and messages that contain extra content after the JSON object.
- Trim `InvoiceNo`, `Country`, `InvoiceDate`, and `CustomerID`. Require a nonempty invoice number, country, and date. Exclude invoices whose trimmed number starts with `C` in either case.
- Require positive quantity and unit price. Preserve rows without a description or customer ID. Normalize blank customer IDs to null and keep leading zeros in nonempty IDs.
- Preserve duplicate transaction rows. Calculate `TotalSales` as `Quantity * UnitPrice` with Spark decimal arithmetic, which produces `decimal(37,8)` with the current input schema.

## Event Time Processing

The producer emits local ISO 8601 text such as `2010-12-01T08:26:00`. Spark uses `try_to_timestamp` to create `EventTime` from `InvoiceDate` and filters rows whose conversion yields null. The Spark session uses UTC as the processing convention for the timezone-free Excel values. It preserves the clock time displayed in Excel. The original `InvoiceDate` text is available before aggregation. Spark timestamps have microsecond precision.

## Watermark

The query sets a 10-minute event-time watermark before grouping. Spark advances the watermark from the latest event time it has observed. It can then finalize windows and evict their aggregation state. A late row can update a window while the window remains eligible for updates. A row that arrives after Spark has finalized its window can be dropped. The local window test exercises both cases.

## Hourly Window Aggregation

The grouping keys are `Country` and the one-hour tumbling window on `EventTime`. Windows include the start and exclude the end. The query sums the transaction line values and counts the accepted rows in each group.

## Output Schema

| Column | Spark type | Meaning |
| --- | --- | --- |
| `WindowStart` | `timestamp` | Inclusive start of the hour in the UTC processing convention |
| `WindowEnd` | `timestamp` | Exclusive end of the hour |
| `Country` | `string` | Trimmed country from the transaction |
| `HourlyTotalSales` | `decimal(38,8)` | Exact decimal sum of the transaction line values within the group |
| `TransactionCount` | `long` | Number of accepted transaction rows in the group |

## Output Mode

The console sink uses Append mode. Each result represents a finalized group whose window end has been reached by the watermark. A console printout is for inspection. The durable output and recovery test uses a Parquet file sink with its own commit metadata.

## Checkpoint and Recovery

`RetailStreaming` creates a fresh temporary checkpoint on every invocation. This is appropriate for replaying the test topic. A new query uses the configured starting offsets. A compatible query resumed from the same checkpoint uses the saved progress and aggregation state.

For operational use, agree on a durable, configurable checkpoint path per logical query and a separate path for tests. Keep the source, sink, and stateful query compatible when reusing a checkpoint. Changes to the grouping, aggregate state schema, or state partitioning may require a new checkpoint and a planned replay. The current application does not expose a production checkpoint path.

The local recovery test stops and restarts the same file-source query with the same checkpoint and Parquet output path. Checkpoint recovery restores progress and the open aggregation state. Output guarantees also depend on the sink. For example, Spark's file sink tracks committed batches in `_spark_metadata`. An external sink needs its own transactional or idempotent write strategy. The console sink is unsuitable for proving exactly-once output.

## Runtime Settings Review

| Setting | Current application | Proposed team configuration |
| --- | --- | --- |
| Bootstrap server | Hardcoded `localhost:9092` in Producer and Spark | Expose a shared deployment setting |
| Topic | Hardcoded `retail-transactions` | Expose a deployment setting |
| Checkpoint location | New test directory on every Spark run | Require a stable path for operational runs and a separate test path |
| Starting offsets | Hardcoded `earliest` | Explicitly choose replay or new-data behavior for a fresh query |
| Watermark delay | One Scala constant, `10 minutes` | Expose a setting if different deployments need different lateness |
| Window duration | Hardcoded `1 hour` | Keep it in the output contract and expose it only if another granularity is required |
| Spark master | Set in code to `local[2]` | Let deployment supply it with `spark-submit --master` |
| Output mode | Hardcoded `append` | Keep Append for finalized results and review mode together with the sink |

These changes are proposals for the team to agree on. The current source and production settings are unchanged in this testing stage.

## Windows PowerShell Commands

Run from the project root with JDK 21, sbt 1.10.3 and `SPARK_HOME` pointing to Spark 4.2.0. The application uses Scala 2.13.18.

```powershell
docker compose up -d
docker compose ps
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic retail-transactions

sbt '-Dsbt.server.forcestart=true' '-Dsbt.server.autostart=false' compile package

$jar = '.\target\scala-2.13\ecommerce-sales-analysis_2.13-0.1.0-SNAPSHOT.jar'
$submit = "$env:SPARK_HOME\bin\spark-submit.cmd"

& $submit --class RetailCleaningTest $jar
& $submit --class RetailEventTimeTest $jar
& $submit --class RetailWindowAggregationTest $jar
& $submit --class RetailRecoveryTest $jar

& $submit --class RetailStreaming `
  --packages 'org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0' `
  $jar
```

Run each Spark application after the preceding one exits. Stop the console stream with Ctrl+C after the results appear. These commands consume existing Kafka data. The first Spark run may need network access to resolve connector dependencies.

## Testing Results

Compilation and JAR packaging passed with sbt 1.10.3 and JDK 21. The tests ran sequentially with Spark 4.2.0.

| Test | Observed result |
| --- | --- |
| `RetailCleaningTest` | 29 inputs, 9 retained and 20 excluded. The test also verified schema, exact line totals, and duplicate retention. |
| `RetailEventTimeTest` | 7 cleaned rows entered timestamp conversion. Five passed and two invalid dates were excluded. |
| `RetailWindowAggregationTest` | Three final groups. An in-range late row contributed to the total, one row for a closed window was dropped, and two groups were evicted at the first close. |
| `RetailRecoveryTest` | Four inputs before restart and two new inputs after restart. Three unique finalized groups in Parquet. The previous finalized row appeared once and the two open groups resumed with their previous totals. |

During the Kafka run, Spark consumed the 100 existing records at offsets 0 through 99. The first and next Kafka offsets were 0 and 100 before and after the test. The Spark watermark reached 09:27 UTC in the processing convention. An independent decimal calculation over the Kafka messages produced the expected totals shown here.

| Hour on 2010-12-01 | Country | Expected sales | Actual sales | Rows | Result location |
| --- | --- | ---: | ---: | ---: | --- |
| 08:00–09:00 | France | 855.86000000 | 855.86000000 | 20 | Console |
| 08:00–09:00 | United Kingdom | 527.95000000 | 527.95000000 | 26 | Console |
| 09:00–10:00 | United Kingdom | 1739.12000000 | 1739.12000000 | 54 | Open aggregate in the State Store |

The 46 rows in finalized groups and 54 rows in the open group account for the 100 Kafka inputs. The test reused the existing topic without publishing new messages.

A local check passed the first 100 Excel rows through `ExcelReader` and `Producer.toJson`. All fields, JSON types, and row order matched the 100 Kafka payloads. The Spark parsing, cleaning, and time conversion stages each retained all 100 test rows. The open aggregate was read directly from the completed Kafka checkpoint. The disk stayed above 5 GiB throughout the tests.

The recovery test finalized the United Kingdom group for 07:00–08:00 at 8.00000000 before stopping. After restarting with the same checkpoint, it finalized the 08:00–09:00 groups at 0.90000000 for France and 3.53810205 for the United Kingdom. The test covers a controlled stop and restart on local files and Parquet.

## Known Limitations

- Append mode emits a window only after the event-time watermark reaches its end. A finite Excel replay can leave its last windows open. Stopping the query or exhausting the source does not advance event time.
- The console displays at most 100 rows per micro-batch. Use a durable sink for operational results.
- The local single-broker configuration has replication factor one. It is suitable for project tests.
- Run the Spark applications through `spark-submit`. Running them directly with sbt can expose the project's Jackson Databind 2.23 dependency to Spark's Jackson Scala 2.21 module. The tests use the installed Spark runtime.
- Rows with material inputs beyond four fractional decimal places may lose precision when parsed into the current decimal schema. Validate the precision contract before adopting another source.

## Integration Notes

- **Approximate customers.** Add an `approx_count_distinct(CustomerID, relativeSD)` measure to the same country and hour aggregation in a future version. Spark uses HyperLogLog++. Compute it from cleaned transaction rows, where blank IDs are already null. Retain these rows in the sales sum. Plan a new checkpoint for the changed state schema.
- **MongoDB handoff.** Pass finalized rows with a stable key formed from `WindowStart`, `WindowEnd`, and `Country`. Agree on a unique compound index and write idempotent upserts for that key so a retried batch can safely write the same group again. Store timestamps consistently as UTC date values. Validate decimal precision before mapping Spark's `decimal(38,8)` to MongoDB Decimal128, which supports up to 34 significant digits.
- **Finishing a bounded replay.** The team can agree on a separate bounded reconciliation of the remaining windows, an explicit end-of-replay protocol that safely advances event time, or provisional upserts through an Update mode design with a separate finalization rule. Choose the method and output contract together before deployment. No tail-finalization mechanism is implemented here.

## References

- [Spark Structured Streaming and output sinks](https://spark.apache.org/docs/4.2.0/streaming/apis-on-dataframes-and-datasets.html)
- [Spark Kafka integration](https://spark.apache.org/docs/4.2.0/streaming/structured-streaming-kafka-integration.html)
- [Spark aggregate functions](https://spark.apache.org/docs/4.2.0/sql-ref-functions-builtin.html#aggregate-functions)
- [MongoDB BSON types](https://www.mongodb.com/docs/manual/reference/bson-types/#decimal128-bson-data-type)
