# Final End-to-End Test Report

**Run date:** 2026-12-14  
**Environment:** Windows 11, JDK 21.0.9, Scala 2.13.18, Spark 4.2.0, Kafka 4.4.0, MongoDB 8.0.34, Node/Next.js dashboard.  
**Scope:** full actual UCI Online Retail workbook, isolated topic/database/checkpoint. No production database or existing primary checkpoint was cleared.

## Executive result

The complete workbook run **finished**: 541,909 source lines were attempted and all 541,909 received Kafka `acks=all` acknowledgments (zero callback failures). Spark read through Kafka offset 541,909, MongoDB stored 4,566 hourly summaries, and an independent batch computation from the actual workbook produced the same hourly output. Sales, transaction counts, and HLL estimate sums matched exactly; no hourly key was missing, extra, or duplicated. `BatchAnalytics` created 1,554 daily summaries and its persisted-data validation reported 38 countries, 1,554 country/date groups, 1,554 matches, zero mismatches/missing/duplicates, and GBP 0 absolute difference.

The full test does **not** meet every configured performance goal: the producer averaged 95.27 acknowledged records/s against its 100/s target. Spark's per-batch processed-rate averaged 254.53 rows/s across 157 active progress samples, but 30 samples were below 200/s. Its whole-run input rate was bounded by the producer and averaged about 95.5 rows/s. The complete replay took 5,688.2 seconds (94m48s). This demonstrates that the pipeline can sustain the actual incoming rate, not that 200/s was maintained in every batch.

## Architecture and run isolation

```text
Actual UCI XLSX -> Scala/POI producer -> Kafka -> Spark Structured Streaming
 -> UTC hourly/country aggregation + HLL++ -> MongoDB hourly_sales
 -> BatchAnalytics/Spark SQL -> MongoDB daily_analytics -> Next.js dashboard APIs/UI
```

Test topic: `retail-final-e2e-20261214` (one partition). Test databases: `retail_final_expected_20261214` (independent source-derived batch baseline) and `retail_final_stream_20261214` (stream output). Checkpoint: `checkpoints/retail-final-e2e-20261214`. Stream trigger: 5 seconds; watermark 10 minutes; one-hour windows; no `maxOffsetsPerTrigger` cap. Dashboard was configured to read the stream database on port 3102.

## Actual commands

```powershell
# Full source-derived baseline
$env:MONGODB_URI = 'mongodb://localhost:27017'
$env:MONGODB_DB = 'retail_final_expected_20261214'
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class MongoHourlySales --master 'local[2]' --packages 'org.mongodb.spark:mongo-spark-connector_2.13:11.1.0' $jar batch
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class BatchAnalytics --packages 'org.mongodb.spark:mongo-spark-connector_2.13:11.1.0' $jar

# Full isolated stream, running in a separate terminal from the producer
$env:KAFKA_TOPIC = 'retail-final-e2e-20261214'
$env:MONGODB_DB = 'retail_final_stream_20261214'
$env:SPARK_CHECKPOINT_DIR = 'checkpoints/retail-final-e2e-20261214'
$env:SPARK_TRIGGER_INTERVAL = '5 seconds'
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class MongoHourlySales --master 'local[2]' --packages 'org.mongodb.spark:mongo-spark-connector_2.13:11.1.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0' $jar stream

# Full actual workbook producer; no maxRecords argument means all rows
$env:PRODUCER_RATE = '100'
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class Producer --packages 'org.apache.poi:poi-ooxml:6.0.0,org.apache.kafka:kafka-clients:4.4.0,org.mongodb:mongodb-driver-sync:5.1.4' $jar

# Batch analytics and independent persisted comparison
$env:MONGODB_DB = 'retail_final_stream_20261214'
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class BatchAnalytics --packages 'org.mongodb.spark:mongo-spark-connector_2.13:11.1.0' $jar
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class BatchAnalyticsValidation --packages 'org.mongodb.spark:mongo-spark-connector_2.13:11.1.0' $jar
```

The displayed commands document tested command shapes; the original XLSX was read using the repository's `ExcelReader.DefaultPath`. The full run logs ended with: `Records attempted: 541909`, `Records sent successfully: 541909`, `Records failed: 0`, and `Average acknowledged records/second: 95.27`. Spark telemetry ended at totalInputRows 541,909, start/end offset 541,909, and backlog 0.

## Data correctness results

| Check | Actual result | Status |
|---|---:|---|
| Source workbook rows | 541,909 | PASS |
| Kafka attempted / acknowledged / failed | 541,909 / 541,909 / 0 | PASS |
| Spark total input rows / final offset | 541,909 / 541,909 | PASS |
| Accepted transaction lines in hourly results | 530,104 | PASS |
| Hourly documents | 4,566; no duplicate logical keys | PASS |
| Gross sales (positive quantity × positive unit price) | GBP 10,666,684.54400000 | PASS |
| Return count and separately tracked amount | 0 / GBP 0.00000000 | PASS for this source under documented policy |
| HLL estimate sum across country/hour groups | 17,037 (not an exact global unique count) | PASS |
| Hourly source-derived comparison | 4,566 matched; 0 missing/extra/mismatch; absolute sales difference 0; transaction-count and HLL sum differences 0 | PASS |
| Daily validation | 38 countries; 1,554 combinations; 1,554 match; 0 mismatch/missing/duplicate; difference 0.0000000 | PASS |

Cancelled invoices are excluded by the existing `InvoiceNo`-starts-with-C rule. Negative quantities with positive prices are represented in `HourlyReturnAmount`/`ReturnCount`, not added as positive gross sales. This workbook had no valid priced non-cancelled return lines. Invalid timestamps/prices/quantities and incomplete records are filtered by the existing cleaning logic; thus 11,805 source lines are not included in accepted sales, including the 9,288 cancelled lines identified by the source inspection. The producer/Spark input count proves message ingestion, while the independent source-derived aggregate proves the documented business filtering and output totals.

## Dashboard verification

The production build's `/api/metrics`, `/api/days`, `/api/hourly?day=2010-12-01`, and `/api/daily?day=2010-12-01` were called on port 3102, with the dashboard database pointed at `retail_final_stream_20261214`. The APIs returned actual data, including all source dates and stored hourly/daily results. The UI showed two consecutive five-second metrics refreshes during the live run: the producer acknowledgment count and Spark batch/input/backlog fields changed between observations. Thus dashboard refresh was visually observed against the actual full-run stream database. After stopping Spark, `/api/metrics` marked Spark `stale`, as intended.

## Restart and duplicate caveat

After full processing, ten previously sent source rows were replayed to the isolated Kafka topic. Spark resumed from the existing checkpoint offset 541,909 and consumed offsets 541,909–541,919. Mongo remained at 4,566 documents, 530,104 accepted lines, and GBP 10,666,684.544 gross sales. These old events were more than the 10-minute watermark behind the current event-time watermark, so Spark treated them as late; this confirms no late-replay inflation in this scenario, but it is **not** proof of indefinite EventId deduplication across a fresh checkpoint or before watermark expiry.

An initial restart attempt exposed an operational Windows issue: the `spark-submit` shell was interrupted while its child Java process continued. A second process then collided with the active checkpoint at offset 1139 (`FileAlreadyExistsException`). Both identified test-only Spark processes were stopped; one restarted process recovered the checkpoint and consumed the ten late rows. Do not run two stream instances concurrently against one checkpoint. This remains a deployment/runbook risk.

## Final status

The actual full-dataset producer→Kafka→Spark→Mongo path, source-derived hourly comparison, daily analytics, database APIs, and browser refresh were verified. The 100/s producer target was not reached. Spark's active-batch mean exceeded 200/s but not every batch did, and this full test does not prove a separate, isolated sustainable-capacity benchmark at 200/s. Replay deduplication is bounded by the configured watermark; no indefinite exactly-once guarantee is claimed. Detailed performance and reliability measurements are consolidated below in this report.

## Consolidated performance evidence

The measurements below are from the full 541,909-line replay described above and supersede smaller earlier smoke runs where rate and elapsed-time definitions differ.

### Producer

| Metric | Full-run measurement |
|---|---:|
| Attempted / Kafka acknowledged / failed | 541,909 / 541,909 / 0 |
| Overall elapsed time | 5,688.207 s (94m48s) |
| Active send-to-ack interval | 5,677.820 s |
| Average acknowledged throughput | 95.27 records/s overall; 95.44/s active |
| Difference from 100/s target | −4.73 records/s (−4.73%) |

### Spark and backlog

An external collector sampled `/api/metrics` about every 30 seconds: 157 active progress samples (the final idle sample is excluded). `processedRowsPerSecond` is a micro-batch processing rate; `inputRowsPerSecond` is constrained by producer arrival rate.

| Metric | Measurement |
|---|---:|
| Mean input rows/s | 95.53 |
| Mean processed rows/s | 254.53 |
| Processed rows/s range | 108.58–357.78 |
| Samples below / at-or-above 200 rows/s | 30 / 127 of 157 |
| Mean batch execution / range | 1,996 ms / 1,350–4,089 ms |
| Maximum measured trigger overrun | 0 ms |
| Sampled offset backlog / final backlog | 130–358 / 0 records |

The final offset caught up and backlog drained, so Spark sustained the observed incoming rate. The 200/s target was exceeded on average and in most samples, but not every batch; no separate producer-off capacity test was run. A dashboard `schedulingDelayMs` value is the observed trigger overrun derived from batch duration, not a distinct Spark scheduling-lag metric. Docker denied `docker stats`, so per-container/JVM resource use and memory growth were not measured. A handful of host CPU samples cannot identify the limiting component.

### HLL++ benchmark

The benchmark used the same cleaned input for `countDistinct` and Spark `approx_count_distinct` (RSD 0.05), the same country/hour groups, and non-null customer IDs. It warmed each size once and measured three runs. Peak memory below is maximum Spark task `peakExecutionMemory`, not JVM or process memory.

| Input rows | Method | Grouped count (exact / estimate) | Mean relative error | Mean time (min–max) | Peak task execution memory |
|---:|---|---:|---:|---:|---:|
| 10,000 | Exact | 332 | — | 110.32 ms (95.12–139.72) | 33.00 MB |
| 10,000 | HLL++ | 330 | 0.2766% | 142.34 ms (119.44–162.87) | 16.50 MB |
| 50,000 | Exact | 1,496 | — | 108.45 ms (102.89–112.54) | 33.00 MB |
| 50,000 | HLL++ | 1,485 | 0.3055% | 148.00 ms (117.42–169.08) | 16.50 MB |
| 100,000 | Exact | 3,068 | — | 97.52 ms (78.59–111.61) | 33.00 MB |
| 100,000 | HLL++ | 3,052 | 0.1996% | 134.13 ms (114.19–157.44) | 16.50 MB |
| 530,104 | Exact | 17,128 | — | 268.58 ms (250.35–294.95) | 17.25 MB |
| 530,104 | HLL++ | 17,037 | 0.2326% | 250.75 ms (192.00–298.80) | 8.25 MB |

The grouped number is the sum of distinct counts across country/hour groups, not a globally distinct customer total. The observed group-mean relative errors are below the configured 5% RSD target; this statistical target is not a hard bound for every group. This workload shows a clearer task-memory reduction than runtime advantage: HLL++ was slower on the three smaller samples and only modestly faster on the full input, within run-to-run variation.

## Consolidated reliability and regression results

| Check | Actual evidence | Status |
|---|---|---|
| Full actual-source ingestion | 541,909 attempted, acknowledged and consumed; zero producer callback failures; final offset 541,909 and backlog 0 | PASS |
| Source-to-hourly correctness | 4,566 source-derived and Mongo hourly keys matched; no extra/missing/mismatch, duplicate or sales/count/HLL-sum difference | PASS |
| Daily analytics | `BatchAnalytics` + persisted comparison: 38 countries, 1,554 groups, 1,554 matches, zero mismatch/missing/duplicate, GBP difference 0 | PASS |
| Kafka unavailable | Isolated test against `localhost:1`; one attempted, zero acknowledged, one failed, nonzero exit | PASS for failure detection/counter |
| Mongo unavailable then restored | Isolated sink at `localhost:27019` raised `MongoTimeoutException` and aborted; same checkpoint on restored URI wrote the retained record once (one document, transactionCount 1, GBP 15.30) | PASS for failure detection/recovery |
| Replay after full stream | Ten duplicate rows were consumed after offset 541,909; aggregate stayed at 4,566 documents / 530,104 lines / GBP 10,666,684.544 | PARTIAL: events were older than the watermark and late-dropped; not proof of in-watermark or indefinite deduplication |
| Concurrent use of checkpoint | Second process collided at offset file 1139 while the prior Java child was still active (`FileAlreadyExistsException`) | FAIL for operator workflow; one owner subsequently resumed successfully |
| Mongo logical duplicates | No duplicate `(Country, WindowStart, WindowEnd)` keys in full-run summaries; unique key/upsert behavior | PASS |
| Dashboard | APIs returned actual isolated Mongo rows; two visual snapshots about 6.5 seconds apart showed changing producer/Spark metrics; stale state appeared after Spark stopped | PASS |

No exactly-once guarantee is claimed. Kafka producer idempotence protects session retries, the Spark checkpoint recovers offsets/state, watermark-bounded `EventId` deduplication suppresses duplicates only while state is retained, and Mongo replaces/upserts aggregate keys. These pieces do not guarantee suppression of arbitrary replays after state expiry or checkpoint replacement. Avoid running concurrent stream instances against one checkpoint; on Windows, confirm the `spark-submit` child JVM has exited before restarting.

## Build and automated checks at cleanup

After documentation consolidation began, the following checks were executed in the current workspace:

| Check | Command | Result |
|---|---|---|
| Scala package | `$env:JAVA_TOOL_OPTIONS='-Dsbt.boot.directory=<repo>\target\sbt-boot'; sbt package` | PASS, sbt 1.10.3 / JDK 21.0.9 |
| Dashboard unit tests | `npm.cmd test` from `dashboard/` | PASS, 5 files / 25 tests |
| Dashboard lint | `npm.cmd run lint` from `dashboard/` | PASS, exit code 0 |
| Dashboard production build | `npm.cmd run build` from `dashboard/` | PASS; Next.js compiled, TypeScript passed, dashboard/API routes generated |

Older 1,000- and 5,000-row runs measured about 64 acknowledged records/s using different total-duration accounting. They are retained only as historical smoke evidence and must not replace the complete-run 95.27/s figure above. Likewise, earlier reports differed on whether browser refresh and full-file integration were verified; this report records the later full-run and browser evidence as authoritative.
