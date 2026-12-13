# E-Commerce Sales Analysis — Comprehensive Project Audit

**Audit date:** 13 December 2026  
**Scope:** Current repository working tree, available UCI XLSX, running local Docker services, current Spark processes and dashboard APIs.  
**Method:** Static source/configuration review plus non-destructive runtime checks. No source files were edited as part of this audit. The repository already had uncommitted changes when the audit began; these are called out below.

## 1. Executive Summary

The project is **not fully compliant** with the proposal. The strongest parts are the Scala XLSX reader/JSON publisher, Kafka topic, Spark event-time cleanup and hourly aggregation, HyperLogLog++ aggregation, MongoDB persistence, and a live dashboard that reads actual database data. The current running stream was observed writing additional hourly rows while the dashboard API returned those rows.

The largest proposal mismatch is that the required **Python producer is implemented in Scala** in `src/main/scala/Producer.scala`. The configured default producer rate is 100 records/second, but that actual rate has not been measured. Spark SQL daily analytics are implemented in `BatchAnalytics.scala`, but during this audit the `daily_analytics` collection did not exist and the job was not executed because it writes/overwrites database state. The dashboard therefore relies on its documented hourly fallback for KPIs.

### Coverage result

The coverage matrix contains **23 requirements**: **14 PASS, 7 PARTIAL, 1 FAIL, 1 NOT VERIFIED**. Strict completion counts only PASS: **14 / 23 = 60.9%**. Partial and unverified items are not counted as complete. A feature marked PASS may still have production-readiness caveats listed in findings.

### Critical conclusion

- **Proposal compliance:** No. The producer language requirement is not met, throughput and replay safety are not fully demonstrated, and the daily analytics stage has not been verified in the current runtime.
- **Current live path:** The currently running Scala Producer → Kafka → Spark stream → MongoDB → dashboard API path is functioning in this environment. MongoDB `hourly_sales` grew from 3,406 to 3,742 and then 3,921 documents during audit observations. The dashboard APIs returned 253 dates, 18 rows for the latest queried day, and four benchmark records.
- **Full clean-start end-to-end run:** Not performed from an empty system during this audit. Existing producer/stream processes and persisted data were already present.
- **HLL++:** Genuine Spark `approx_count_distinct` with relative standard deviation `0.05` is used by the hourly aggregation and benchmark. Exact comparison uses `countDistinct` over the same cached cleaned dataset. Benchmark measurements exist, but memory scope and reproducibility need stronger treatment.
- **Dashboard:** It displays database-backed data, not hardcoded sales rows. The dashboard tests and lint pass. It polls every 30 seconds in the current working tree.

## 2. Architecture Overview

The implemented path is:

```text
data/Online Retail.xlsx
  → ExcelReader (streaming XLSX parser)
  → Producer (Scala JSON publisher; default target 100 records/second)
  → Kafka topic retail-transactions
  → MongoHourlySales / RetailStreaming (Spark Structured Streaming)
  → MongoDB retail.hourly_sales
  → Next.js API routes
  → dashboard charts and KPI cards
```

The separate benchmark path reads the XLSX using the same reader and JSON serialization, applies the same Spark parse/clean/event-time functions, compares `countDistinct` with `approx_count_distinct`, and writes to `retail.hll_benchmark`.

The separate daily analytics path reads `hourly_sales`, aggregates by country and UTC date, joins those daily totals back to hourly rows, and writes country/day totals to `retail.daily_analytics`. The current dashboard uses these daily totals when available and otherwise computes sales/top-country KPIs from the hourly documents.

## 3. End-to-End Data Flow and Runtime Evidence

### Static flow

1. `ExcelReader.foreachRecord` parses the first worksheet, validates required headers, preserves optional/missing fields, and yields `RetailTransaction` records.
2. `Producer.toJson` writes all eight dataset columns as JSON. Numeric quantity/price remain JSON numbers; absent values become JSON null.
3. Kafka receives each JSON record on `retail-transactions` with no Kafka key, `acks=all`, and producer idempotence enabled.
4. `MongoHourlySales.runStream` reads Kafka values, uses `RetailStreaming.parseTransactions`, cleans and timestamps records, groups by one-hour windows and country, and writes updates to MongoDB using replacement upserts keyed by `(WindowStart, WindowEnd, Country)`.
5. Dashboard API routes query MongoDB directly. `useJson` polls on an interval and the dashboard recomputes chart/KPI data from each response.

### Runtime evidence gathered

- Dataset file was present: `data/Online Retail.xlsx`, 23,715,344 bytes.
- `ExcelReaderTest` completed successfully with the provided full dataset: **541,909** records, **135,080** missing CustomerIDs, and **9,288** cancellation invoice lines retained by the reader.
- `docker compose ... ps`: Kafka and MongoDB were both healthy.
- Kafka topic description: `retail-transactions`, one partition, replication factor one; leader and ISR were present.
- MongoDB indexes: unique `{WindowStart:1, WindowEnd:1, Country:1}` on `hourly_sales`; unique `{Dataset:1}` on `hll_benchmark`.
- Live process inspection found an active `MongoHourlySales ... stream` Spark process and active `Producer ... paced 5000 30` Spark process.
- MongoDB `hourly_sales` count changed from **3,406 → 3,742 → 3,921** during observations. The latest observed document was an hourly row for the United Kingdom and included sales, transaction count, and estimated customers.
- Dashboard API checks returned 253 available dates, 18 hourly rows for the latest day queried, and four benchmark rows. An example API row contained a timestamp, country, sales, transaction count and estimated customer count matching the MongoDB data contract.
- `daily_analytics` did **not** exist at audit time. Therefore Spark SQL daily output was not runtime-verified.
- A clean-start end-to-end run and event-by-event equality across XLSX, Kafka and MongoDB were not performed. The observed live pipeline already had state and persisted rows.

## 4. Requirement Coverage Matrix

| Requirement | Expected implementation | Actual implementation | Status | Evidence |
|---|---|---|---|---|
| UCI historical XLSX input | Read approximately 542k invoice lines from XLSX | Reads full XLSX; observed 541,909 rows | PASS | `ExcelReader.scala`; `ExcelReaderTest` output |
| Python producer | Python reads and replays XLSX | Producer is Scala (`object Producer`) | FAIL | `src/main/scala/Producer.scala`; no Python source or Python dependency manifest found |
| Event fields and JSON types | Preserve required fields, numeric types, null handling | All eight source fields serialized; numeric values remain JSON numbers; absent values become null | PASS | `Producer.toJson`; `ProducerJsonTest` passed |
| XLSX schema/date handling | Correct columns, types, nulls, dates | Header validation, decimal parsing, optional values, Excel date system handling; full reader run passed | PASS | `ExcelReader.scala`; `ExcelReaderTest` output |
| Initial rate and actual throughput | Initial 100 events/second and demonstrate configured/actual rate | Default target is 100/s; separate paced mode sends 5,000 records every 30 seconds; actual sustained throughput has not been measured | PARTIAL | `Producer.DefaultRate`, `waitForSlot`, `runPaced`; observed active paced process only |
| Kafka topic and configuration | `retail-transactions`, delivery and connection behavior | Live topic exists with one partition/replica; producer uses localhost, `acks=all`, idempotence | PASS | `docker-compose.yml`; live `kafka-topics --describe`; `Producer.scala` |
| Loss, duplicates, replay behavior | Avoid unintended loss/duplication | No Kafka event key or event-ID dedupe; idempotence only protects producer retries in a session. Replaying source rows can append duplicates and inflate totals | PARTIAL | `Producer.scala`; replay/reset section in `dashboard/README.md` |
| JSON validation and cleaning | Reject invalid/incomplete rows and cancellations | Malformed JSON rejected; C-prefixed invoices, nonpositive quantity/price, blank country/date rejected; missing customer/description allowed | PARTIAL | `RetailStreaming.parseTransactions`, `cleanTransactions`; `RetailCleaningTest` |
| Event time and hourly windows | UTC event time, country/hour aggregation | ISO timestamp conversion, UTC session, one-hour tumbling windows; tests validate boundaries | PASS | `RetailStreaming.scala`; `RetailEventTimeTest`, `RetailWindowAggregationTest` |
| Watermark/late event/recovery | 10-minute watermark, late handling, recoverable stream | 10-minute watermark; local window test exercises accepted late and dropped post-finalization event; local file/Parquet checkpoint recovery test passed | PASS | `RetailStreaming.scala`; `RetailWindowAggregationTest`, `RetailRecoveryTest` |
| Sales and returns semantics | Correct sales calculation and clear return handling | `Quantity * UnitPrice`; only positive quantity/price retained and C invoices excluded. Output is positive gross sales, not net sales; negative-quantity returns are discarded | PARTIAL | `RetailStreaming.cleanTransactions`; no return/net metric in Mongo contract |
| MongoDB hourly persistence and duplicate key | Persist typed hourly summary, unique key and retrieval | Live documents/API data observed; unique compound index exists; upsert replaces keyed rows | PASS | `MongoHourlySales.scala`; `mongo/init/01-indexes.js`; live MongoDB queries |
| Spark SQL daily totals | Aggregate/join hourly to country/day results for dashboard | `BatchAnalytics.addDailyTotals` implements country/date aggregation and join, then writes daily collection; collection absent and job not executed in audit | NOT VERIFIED | `src/main/scala/BatchAnalytics.scala`; live collection check showed `daily_analytics` absent; write job deliberately not run |
| Genuine HLL++ at 5% RSD | `approx_count_distinct(CustomerID, 0.05)` by country/hour | Implemented in hourly aggregation and benchmark with exact `countDistinct`; null IDs are ignored by both aggregate functions | PASS | `RetailStreaming.aggregateHourlySales`; `HLLBenchmark.exactCount`, `approximateCount` |
| HLL exact comparison and error | Same cleaned data, grouped same way, calculate relative error | Same cached cleaned event-time DataFrame; grouped by same hourly window/country; mean absolute relative error across nonzero exact groups | PASS | `HLLBenchmark.scala` |
| Benchmark several sizes and actual results | Multiple sizes, runtime/error/memory | Code runs 10k/50k/100k samples when available and Full; four actual MongoDB benchmark documents/API rows observed | PASS | `HLLBenchmark.scala`; `hll_benchmark` count/API returned 4 |
| Benchmark measurement quality | Trustworthy/reproducible elapsed time and memory | Runtime is one `collect()` measurement per method/size; memory is max TaskMetrics peak execution memory across tasks, not process heap or total concurrent memory; no repeated trials/warmup | PARTIAL | `HLLBenchmark.measureCount`; `PeakExecutionMemoryListener.scala` |
| Hourly sales/peak chart | Real hourly sales and peak indicator | Built from queried Mongo rows; line chart highlights max hour | PASS | Dashboard API evidence; `dashboard/lib/pivot.ts`; `HourlySalesChart.tsx` |
| Country customer chart | Estimated distinct customers per country/hour | Built from Mongo `EstimatedCustomers`; top six and optional UK exclusion | PASS | `queries.ts`, `pivot.ts`, `CountryCustomersChart.tsx`; observed hourly API rows |
| KPI values | Total, peak hour, top country for selected UTC day | Peak is from hourly rows; total/top country use matching daily batch rows or documented hourly fallback | PASS | `kpi.ts`; `Dashboard.tsx`; API returned real hourly data |
| Live dashboard refresh | New results displayed without manual reload | Polls API every 30 seconds; observed Mongo count increasing while API returned rows | PASS | `Dashboard.tsx`, `useJson.ts`; runtime process/API/DB observations |
| Full integrated pipeline from clean start | Verify all stages together, including SQL daily results | Live streaming-to-Mongo-to-dashboard behavior observed; no clean-start reconciliation or daily SQL execution in audit | PARTIAL | Running process inspection, database count changes, dashboard API check; `daily_analytics` absent |
| Documentation/security/config consistency | Accurate setup, secure configs, tests and dependencies | Local plaintext Docker setup appropriate for demo; hardcoded endpoints; root README and integration doc still describe earlier/planned state; several commands require extra runtime packages; local Mongo Windows service can shadow Docker Mongo | PARTIAL | `README.md`, `docs/kafka-spark-integration.md`, `dashboard/README.md`, `build.sbt`, `.env.example` |

## 5. Functional and Technical Testing

### Tests run during audit

| Test | Result | Evidence and limitations |
|---|---|---|
| Dashboard unit tests | PASS: 5 files, 25 tests | `npm.cmd test`; covers formatting/transform, query, KPI, pivot/color behavior; does not exercise a browser or live UI interactions |
| Dashboard lint | PASS | `npm.cmd run lint`; no diagnostics |
| Producer JSON test | PASS | `spark-submit --class ProducerJsonTest --packages org.apache.kafka:kafka-clients:4.4.0`; verifies fields, numeric precision, nulls, ISO date |
| Retail cleaning test | PASS | 29 synthetic inputs; 9 retained, 20 excluded; verifies cancellations, invalid values, null fields, decimal multiplication and duplicate row retention |
| Event time test | PASS | 5 timestamp formats retained; invalid/impossible dates rejected; UTC values asserted |
| Hourly window test | PASS | 3 final groups; verifies late event acceptance, post-close drop, eviction, totals and HLL result |
| Checkpoint recovery test | PASS | Restarted a local file-source/Parquet query with same checkpoint; verified old output once and resumed state. This is not a Kafka/Mongo transactional recovery test |
| XLSX reader test | PASS | Full supplied file read: 541,909 records, 135,080 missing CustomerIDs, 9,288 cancellation invoices |
| Kafka → production Mongo stream | PARTIAL | Existing live processes were observed and Mongo row count increased during audit; this is runtime evidence, not a clean-room run or exact message reconciliation |
| MongoDB/API retrieval | PASS | Live Mongo counts/indexes and dashboard API responses checked |
| Spark SQL daily job | NOT VERIFIED | It writes/overwrites MongoDB daily analytics; database collection was absent, and running it would alter persisted state. Static implementation reviewed |
| HLL benchmark | Existing result set observed | Four rows in Mongo/API. Audit did not rerun benchmark because it writes database rows and existing actual results were present. Screenshot/results from session are not independently reproducible within this audit run |

### Tests that failed to start before corrected execution

- `ProducerJsonTest` without `--packages org.apache.kafka:kafka-clients:4.4.0` failed with `NoClassDefFoundError: org/apache/kafka/clients/producer/Callback`; rerunning with the package succeeded.
- `ExcelReaderTest` without POI packages failed with `NoClassDefFoundError: DataFormatter`; rerunning with `--packages org.apache.poi:poi-ooxml:6.0.0,org.apache.kafka:kafka-clients:4.4.0` succeeded.
- `npm test` through PowerShell's `npm.ps1` was blocked by execution policy; `npm.cmd test` succeeded without changing policy.

## 6. HyperLogLog++ Benchmark Verification

### What is implemented

- Hourly production estimate: `approx_count_distinct(CustomerID, 0.05)` grouped on `window(EventTime, "1 hour")` and country.
- Exact comparator: `countDistinct(CustomerID)` with the same grouping.
- The benchmark reads and cleans one dataset, caches the full DataFrame, derives size-limited samples from it, and measures exact and approximate aggregations separately.
- Per-group relative error is `abs(approx - exact) / exact`; the displayed mean is the average over groups with a nonzero exact count, multiplied by 100.
- Four records were present in `hll_benchmark` and served by `/api/benchmark`, corresponding to 10k, 50k, 100k and Full in the displayed table.

### Limitations

- `0.05` is the algorithm's requested relative standard deviation, not a guarantee that every group or this single run has <=5% error.
- Benchmark uses one timing per size/method, without warmups, repeated trials, variance/confidence intervals, or explicit ordering of sampled records. Results are machine/runtime dependent.
- `PeakExecutionMemoryListener` observes Spark task `peakExecutionMemory` and stores the maximum task value. It is not JVM heap, whole-process memory, or summed concurrent task memory. The dashboard wording should clearly retain this narrower meaning.
- Very small exact groups have high influence on mean relative error. The report/table currently does not disclose group count, per-group distribution, or alternative aggregate error metrics.
- Existing benchmark documents prove output exists, but benchmark was not rerun in this audit; raw environment-specific values are therefore not certified as reproducible.

## 7. Data Accuracy and Business Logic

- **Gross sales:** calculated as decimal `Quantity * UnitPrice`, summed by country/hour. The logic is exact decimal arithmetic within declared precision.
- **Cancellation handling:** invoices whose trimmed invoice number starts with `C` (case-insensitive) are excluded.
- **Returns:** all `Quantity <= 0` rows are excluded, including negative-quantity returns. As a result, the chart represents accepted positive gross sales, not net sales after returns. No return/refund metric is reported.
- **Price/quantity validation:** nonpositive unit prices and quantities are rejected.
- **CustomerID:** nullable string; blank becomes null; missing IDs remain eligible sales but do not contribute to distinct counts. Leading zeroes are preserved.
- **Time:** source local clock values are interpreted in a Spark UTC session; windows are one-hour half-open intervals `[start,end)`. The dataset itself has no explicit timezone marker, so UTC is a project convention rather than a source-provided offset.
- **Daily consistency:** daily totals group hourly rows by country and `to_date(WindowStart)` and join on `(Country, Date)`. Current code is reasonable for UTC-aligned one-hour windows. The daily collection was absent, so live agreement was not checked.
- **Replays:** row duplicates are retained by the cleaner. Kafka producer idempotence does not deduplicate a full source replay. Replaying the same event rows can inflate streaming aggregates unless topic/checkpoint/data are reset or event IDs are deduplicated.

## 8. Kafka and MongoDB Integration Review

### Kafka

- Compose defines Apache Kafka 4.4.0 in single-node KRaft mode, topic `retail-transactions`, one partition and replication factor one.
- Live broker health/topic metadata passed. Host-side producer and Spark use `localhost:9092`; containers use `kafka:29092`.
- Local PLAINTEXT is appropriate only for a local demo. Producer has no key and there is no durable event-level deduplication identity.
- Producer callbacks count send successes/failures; observed process invocation was paced mode. Audit did not compare attempted/successful counts against Kafka offsets for the full file.

### MongoDB

- Docker MongoDB was healthy and contained real hourly documents. Unique hourly compound index and benchmark dataset index were verified.
- `MongoHourlySales.writeToMongo` uses replace/upsert keyed by window/country, preventing duplicate aggregate documents when a result is retried. It does not itself protect against duplicate input transactions.
- Hourly `HourlyTotalSales` is cast to DecimalType(34,8) for Decimal128 compatibility. Document field types observed matched the declared contract.
- `daily_analytics` was absent; the init script only creates `hourly_sales` and `hll_benchmark` plus their indexes.
- A local Windows MongoDB service previously caused Spark and dashboard to point at different databases. The current service query showed the Windows service stopped; the project documentation does mention this conflict.

## 9. Spark Streaming and Spark SQL Review

- Parse path checks that a Kafka message is one complete JSON object, then `from_json` uses a nullable schema and rejects corrupt records.
- Cleaning behavior is centralized and shared by streaming and benchmark paths.
- Event time uses `try_to_timestamp`, filters null conversions, and applies a ten-minute watermark before window grouping.
- The production Mongo stream in the current working tree uses `outputMode("update")`, a 30-second processing trigger, and replacement upserts, so current partial hourly results can be surfaced. The live database grew while the stream process was active.
- Persistent checkpoint path is hardcoded to `checkpoints/mongo-hourly-sales`. Resetting it/topic/database manually is required for a fresh demo. Code changes to state schema may require deleting/recreating checkpoint; that is operationally sensitive.
- `BatchAnalytics.addDailyTotals` computes a country/day sum and joins it with hourly rows. `main` then drops duplicates and overwrites `daily_analytics`. The job was not run in audit; daily result storage/retrieval remains unverified.
- `RetailStreaming` console test is not the production Mongo job. Recovery test covers file source to Parquet, not Kafka+Mongo end-to-end exactly-once semantics.

## 10. Dashboard Verification

- Dashboard routes read MongoDB collections through `queries.ts`; no hardcoded sales series is used.
- Runtime APIs returned actual day/hour/benchmark rows. The sample hourly API row fields and Mongo document were consistent.
- `HourlySalesChart` totals all countries per hour and labels the peak; country chart uses estimated customers and can exclude UK.
- KPI total/top-country use daily analytics only when batch data matches hourly rows; otherwise fallback behavior derives them from hourly data. Peak hour is always derived from hourly rows.
- Empty states and database-unavailable handling exist. API errors become 503 for Mongo network/server-selection failures and 500 for unexpected server errors.
- Current polling interval is 30 seconds. This is polling, not push/WebSocket; update visibility has up to approximately one poll/processing interval of latency.
- Browser visual/accessibility behavior was not automated in this audit; API and component logic were inspected, and the UI was already open in the user session.

## 11. Findings and Recommended Fixes

### AUD-01 — Producer implementation language differs from proposal

- **Severity:** High
- **Location:** `src/main/scala/Producer.scala`, `ExcelReader.scala`
- **Problem:** Official proposal requires a Python producer. The repository has no Python producer; the implemented producer is Scala.
- **Impact:** The pipeline can work functionally but does not satisfy the specified producer technology or demonstrate the requested Python integration.
- **Expected:** Python reads XLSX, serializes JSON, and publishes to Kafka at the required rate.
- **Recommendation:** Decide whether the course requirement is strict. If strict, implement and test a Python producer while retaining the same schema/rate/delivery contract. Do not claim this requirement as fulfilled by the Scala implementation.
- **Test:** Read a sample XLSX with Python, assert schema/JSON/nulls, publish to a temporary/test topic, consume and compare message counts/values.

### AUD-02 — Actual producer throughput is not measured

- **Severity:** Medium
- **Location:** `src/main/scala/Producer.scala` (`DefaultRate`, `waitForSlot`, `runPaced`)
- **Problem:** Default target is 100 records/second, but no throughput result is logged or verified. Paced mode is a separate 5,000-record batch every 30 seconds and is not equivalent to 100/s (it creates bursts).
- **Impact:** The proposal's rate behavior cannot be claimed as validated; bursty batches can affect watermark progression and dashboard cadence.
- **Expected:** Configurable rate and measured observed records/second with successful/failed counts.
- **Recommendation:** Add reporting/metrics for elapsed time and successful throughput; use smooth per-event pacing if the demo is intended to model 100/s.
- **Test:** Publish a bounded known number of records, measure elapsed monotonic time and broker offsets, and assert acceptable rate/error bounds.

### AUD-03 — Replay can duplicate transaction effects

- **Severity:** High
- **Location:** `Producer.scala`, `MongoHourlySales.runStream`, `dashboard/README.md`
- **Problem:** Producer idempotence handles retries within a producer session, but each replay appends source rows again. Streaming sum has no transaction-level dedupe key.
- **Impact:** A restart/replay without coordinated topic, checkpoint, and Mongo reset can inflate totals.
- **Expected:** Explicitly safe replay or documented atomic reset procedure.
- **Recommendation:** Add deterministic transaction identity and dedupe state, or enforce a controlled replay/reset workflow that cannot be partially applied. Distinguish aggregate upsert idempotency from input-event idempotency.
- **Test:** Replay the same bounded sample twice; verify totals remain unchanged if exactly-once/replay-safe behavior is claimed, or verify reset procedure restores a clean known state.

### AUD-04 — Return handling is gross-positive only

- **Severity:** Medium
- **Location:** `src/main/scala/RetailStreaming.scala` (`cleanTransactions`)
- **Problem:** All nonpositive quantity/price lines are filtered. Negative-quantity returns therefore disappear rather than reducing sales or appearing as returns.
- **Impact:** Output is gross positive sales; it is not net sales. Requirements request negative/return behavior to be clearly established.
- **Expected:** Documented gross-sales definition or explicit return/refund treatment.
- **Recommendation:** Preserve current logic only if gross positive sales is the approved metric, and label it clearly; otherwise define return treatment and add tests before changing business logic.
- **Test:** Include a sale, cancellation, negative quantity return and zero price row; assert the agreed gross/net result.

### AUD-05 — Spark SQL daily analytics not verified in current integration

- **Severity:** High
- **Location:** `src/main/scala/BatchAnalytics.scala`; dashboard `queries.ts` and `kpi.ts`
- **Problem:** Daily aggregation/join code exists, but `retail.daily_analytics` did not exist during audit and the job was not run. Dashboard currently uses hourly fallback for total/top-country KPIs.
- **Impact:** The architecture's Spark SQL Batch Analytics stage is not demonstrated in the current database state.
- **Expected:** A successful batch run, stored daily rows, and results matching hourly totals by day/country.
- **Recommendation:** On a controlled copy or after preserving current data, run BatchAnalytics and compare daily output with an independent Mongo/hourly sum. Add an automated comparison test.
- **Test:** Assert for each UTC date/country that daily total equals sum of persisted hourly rows, with known data and documented decimal tolerance.

### AUD-06 — Benchmark memory/runtime claims need scope and repeatability

- **Severity:** Medium
- **Location:** `src/main/scala/HLLBenchmark.scala`, `PeakMemoryListener.scala`, `dashboard/components/BenchmarkTable.tsx`
- **Problem:** Memory is maximum per-task Spark execution-memory metric, not total application memory; one timing per method is sensitive to JVM warmup/cache/order and has no variance.
- **Impact:** Dashboard can be interpreted as whole-job memory and stable performance proof when it is narrower and environment-specific.
- **Expected:** Precisely labeled metric, repeated runs, and reproducible methodology.
- **Recommendation:** Rename/document as peak task execution memory; execute warmups and repeated trials, report median/spread, capture Spark/JDK/hardware/config, and decide sample ordering.
- **Test:** Run same benchmark repeatedly on fixed input and compare recorded method, row count, timing distribution, error, and memory metric definition.

### AUD-07 — Documentation is inconsistent with current implementation

- **Severity:** Medium
- **Location:** `README.md`, `docs/kafka-spark-integration.md`, `dashboard/README.md`
- **Problem:** Root README still says the producer/analytics/dashboard are planned. Integration doc describes console Append mode and says HLL/Mongo handoff are future work. Dashboard README describes the newer end-to-end implementation. Build/run commands have also required explicit Kafka/POI runtime packages in observed runs.
- **Impact:** New users can follow outdated instructions or believe implemented features are missing; missing runtime packages produce `NoClassDefFoundError`.
- **Expected:** One accurate, authoritative runbook for the current source and exact dependency commands.
- **Recommendation:** Reconcile architecture/status, stream output mode/trigger, producer modes, package lists, checkpoint/reset instructions, and SQL analytics in docs.
- **Test:** Validate instructions from a clean shell and fresh local volumes while recording each expected output.

### AUD-08 — Current code has uncommitted changes and baseline provenance is unclear

- **Severity:** Low
- **Location:** `dashboard/README.md`, `dashboard/components/Dashboard.tsx`, `src/main/scala/MongoHourlySales.scala`, `src/main/scala/Producer.scala`, `dashboard/package-lock.json`
- **Problem:** `git status --short` showed all these files modified before audit began. The current stream/30-second/paced behavior is in the working tree, but its relationship to the last committed version cannot be established from this audit alone. `package-lock.json` has a large removal diff of optional platform packages despite no package manifest change.
- **Impact:** A clean clone/pull may not reproduce the runtime behavior audited here; dependency lock integrity should be checked before committing.
- **Expected:** Reviewed, intentional changes committed and lockfile consistent with `package.json`.
- **Recommendation:** Review the existing diffs, restore unrelated lockfile changes if unintended, and commit the exact tested version. Audit the committed version separately if it differs.
- **Test:** Compare `npm ci` dependency tree to package manifest and build/test from a fresh checkout.

### AUD-09 — Local deployment settings are not production secure

- **Severity:** Low for course demo; High if exposed beyond localhost
- **Location:** `docker-compose.yml`, `docker-compose.mongo.yml`, `Producer.scala`, `MongoHourlySales.scala`, `BatchAnalytics.scala`, `dashboard/.env.example`
- **Problem:** Kafka uses PLAINTEXT, services bind ports to all interfaces by default, and Scala jobs hardcode local Mongo/Kafka addresses. No credentials are configured.
- **Impact:** Suitable for a local classroom demo, not an exposed/shared deployment.
- **Expected:** Secrets and endpoint/security settings externalized for any non-local deployment.
- **Recommendation:** Keep current setup local-only; for deployment, bind appropriately, enable authentication/TLS, use secret storage, and centralize configuration.
- **Test:** Security/configuration review for target environment; verify no secret values are committed.

## 12. Configuration and Dependency Review

- Scala 2.13.18, sbt 1.10.3, Spark 4.2.0, Java 21, Kafka 4.4.0, Mongo Spark Connector 11.1.0 and MongoDB 8.0 are the documented/current versions.
- `build.sbt` compiles dependencies but Spark runtime jobs still need `spark-submit --packages` for Mongo connector, Kafka client, or POI depending on the class used. Incorrect package lists caused observed `NoClassDefFoundError` failures.
- `dashboard/.env.example` externalizes dashboard Mongo URI/database; Spark and Producer Mongo/Kafka endpoints remain hardcoded.
- Docker services are local-development configuration with a single broker and PLAINTEXT protocol.
- No committed credentials were found in reviewed config files. `.gitignore` excludes local env files and keys.
- `dashboard/package-lock.json` was modified at audit start and removes many optional esbuild/tsx platform entries; `package.json` was unchanged. Review before accepting this lockfile diff.

## 13. Prioritized Recommendations

1. Resolve the Python-vs-Scala producer requirement with the course rubric; implement Python if required.
2. Run `BatchAnalytics` in a preserved/controlled environment and verify `daily_analytics` against hourly sums.
3. Add a replay-safety design or constrain/document replays so source events cannot silently double-count.
4. Measure and report the producer's actual throughput; distinguish smooth 100/s from 5,000-record bursts.
5. Document gross-positive-sales semantics and add explicit return/cancellation examples to tests.
6. Clarify and repeat HLL benchmark methodology; label memory as task execution memory and expose benchmark variability.
7. Reconcile outdated READMEs and ensure all `spark-submit --packages` commands match class dependencies.
8. Review and commit the uncommitted runtime changes and package lockfile intentionally; reproduce from a clean checkout.
9. Keep PLAINTEXT/local endpoints local-only; externalize and secure settings before any shared deployment.

## 14. Final Completion Assessment

| Measure | Result |
|---|---:|
| Total matrix requirements | 23 |
| PASS | 14 |
| PARTIAL | 7 |
| FAIL | 1 |
| NOT VERIFIED | 1 |
| Strict completion (PASS / total) | **60.9%** |

The Spark SQL daily-output requirement is NOT VERIFIED because its write job was intentionally not run against the existing database. Other partially implemented or unmeasured requirements are marked PARTIAL. The audit does not treat any unexecuted check as PASS.

**Is it fully compliant?** No.  
**Does the current live stream-to-dashboard path work?** Yes, for the observed current working tree and already-running local services.  
**Was the full proposal pipeline verified end-to-end from an empty state, including Spark SQL daily analytics?** No.  
**Are HLL++ and benchmark values genuine?** The implementation is genuine Spark HLL++/exact counting and four persisted benchmark rows are present. Metric scope, repeatability, and benchmark rerun were not fully validated.  
**Does the dashboard display real processed data?** Yes. MongoDB and dashboard API evidence confirms real persisted hourly rows; it polls every 30 seconds.

