# Project Audit Summary

**Audit date:** 13 December 2026  
**Conclusion:** The project is not fully compliant with the official proposal.

## Score

- Requirements reviewed: **23**
- PASS: **14**
- PARTIAL: **7**
- FAIL: **1**
- NOT VERIFIED: **1**
- Strict completion: **14 / 23 = 60.9%** (only PASS counts as complete)

## What works

- The supplied UCI XLSX was read successfully: **541,909** records.
- Scala JSON producer serialization, Spark cleaning/event time/hourly aggregation, the ten-minute watermark, HLL++ with `approx_count_distinct(..., 0.05)`, exact count comparison, and local checkpoint recovery have implementation and passing checks.
- Kafka and MongoDB were healthy. During audit observations, the running Spark stream/producer were active and MongoDB `hourly_sales` increased from **3,406** to **3,921** rows. Dashboard APIs returned real hourly data and four persisted benchmark rows.
- Dashboard unit tests passed (**25 tests in 5 files**) and ESLint passed. The UI polls every 30 seconds in the current working tree.

## Main gaps

1. **FAIL — Producer language:** proposal requires Python; actual producer is Scala (`src/main/scala/Producer.scala`).
2. **NOT VERIFIED — Daily Spark SQL analytics:** implementation exists, but `retail.daily_analytics` was absent during audit and the job was not run. Dashboard KPIs use hourly fallback.
3. **PARTIAL — Replay safety:** Kafka idempotence does not deduplicate replayed source events; repeating a replay may double-count transactions.
4. **PARTIAL — Rate evidence:** code defaults to 100 records/second, but actual rate was not measured. The current paced mode sends 5,000-record bursts every 30 seconds.
5. **PARTIAL — Business semantics:** negative-quantity returns are discarded; sales are positive gross sales, not net sales.
6. **PARTIAL — Benchmark methodology:** HLL++ is genuine, but memory is maximum per-task Spark execution memory, not process memory; runtime/memory are single-run measurements without repeatability statistics.
7. **PARTIAL — Documentation/config:** root README and integration notes describe an older/planned architecture; package lists differ by Spark entry point. Existing uncommitted changes need review.

## End-to-end assessment

The observed current live path **Producer → Kafka → Spark stream → MongoDB → dashboard API is working**. A clean-start full-pipeline replay and Spark SQL daily analytics were not verified in this audit. The dashboard displays actual database results rather than fixture data.

## Priority actions

1. Confirm whether the course rubric strictly requires Python; if so, implement and verify a Python producer.
2. Run and independently reconcile `BatchAnalytics` against hourly MongoDB totals in a controlled environment.
3. Define replay deduplication/reset behavior and test that repeated events cannot silently inflate totals.
4. Measure the producer's observed throughput and clarify gross-sales/returns semantics.
5. Repeat benchmark runs, document memory scope, and reconcile stale documentation/working-tree changes.

See [PROJECT_AUDIT_REPORT.md](PROJECT_AUDIT_REPORT.md) for the detailed architecture, evidence, 23-row coverage matrix, test results, business logic review, risks and remediation guidance.
