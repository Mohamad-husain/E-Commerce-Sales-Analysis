# E-Commerce Sales Analysis

Team T18 Big Data Engineering project. The application replays the UCI Online Retail workbook as JSON transaction events, aggregates them with Spark Structured Streaming, stores results in MongoDB, runs daily Spark SQL analytics, and displays actual stored results in a Next.js dashboard.

## Architecture

```text
UCI Online Retail.xlsx -> Scala/Apache POI producer -> Kafka: retail-transactions
 -> Spark Structured Streaming -> MongoDB hourly_sales
 -> BatchAnalytics/Spark SQL -> MongoDB daily_analytics -> Next.js dashboard
```

Spark parses and cleans events, deduplicates stable event IDs while watermark state is retained, uses UTC one-hour country windows with a 10-minute watermark, and estimates distinct purchasing customers with `approx_count_distinct` (RSD 0.05). Its processing-time trigger defaults to 5 seconds and does not cap batches at 200 rows. Spark upserts the current hourly aggregates and their update time to MongoDB. The dashboard polls pipeline metrics and sales data every 5 seconds, follows the day most recently updated by Spark, and rolls the selected day's current hourly aggregates into daily country totals on each poll. BatchAnalytics still persists and validates the full daily SQL results after ingestion. The hourly points are historical event-time hours from the workbook, not the computer's current clock hour.

### Sales definitions and limits

- Invoice numbers beginning with `C` (case-insensitive) are treated as cancellations and excluded.
- Positive `Quantity * UnitPrice` contributes to **gross sales**. A valid negative-quantity line with a positive price is separately represented by return amount/count; it does not reduce gross sales or purchasing customer counts. Zero quantity and invalid/nonpositive prices are rejected. Net sales are not claimed because the dataset does not reliably link a return to its original sale.
- In the verified workbook, 9,288 negative-quantity rows were canceled invoices; the other 1,336 negative-quantity rows had missing/nonpositive prices. Valid priced returns therefore totaled zero.
- Event IDs are deterministic workbook row IDs. Spark's event-ID deduplication is bounded by watermark state, and Kafka idempotence only covers producer-session retries. A new checkpoint or replay outside retained dedup state is not guaranteed to be suppressed. Mongo writes replace/upsert logical hourly keys; this is not an end-to-end exactly-once guarantee.

## Components

- `src/main/scala/Producer.scala`, `ExcelReader.scala`: incremental XLSX reading, JSON serialization, Kafka delivery callbacks, rate limiting, progress metrics.
- `RetailStreaming.scala`, `MongoHourlySales.scala`: shared streaming transformations and the Kafka Structured Streaming entry point, with validation, event-time windows, HLL++, checkpointing and MongoDB hourly upserts.
- `BatchAnalytics.scala`: daily country sales, hourly-to-daily join and persisted-result validation.
- `src/test/scala/`: standalone Scala tests and `BatchAnalyticsValidation`; these are compiled/run manually and are not included in the application JAR.
- `HLLBenchmark.scala`, `PeakMemoryListener.scala`: repeated exact/HLL++ comparison and Spark task execution memory measurement.
- `dashboard/`: Next.js UI and MongoDB-backed API routes for live hourly and daily sales, customers, benchmarks and pipeline metrics.
- `docker-compose.yml`, `docker-compose.mongo.yml`, `mongo/init/01-indexes.js`: local Kafka/MongoDB setup and indexes.
- `scripts/download-data.ps1`: downloads and extracts the workbook from the [UCI Online Retail dataset](https://archive.ics.uci.edu/dataset/352/online%2Bretail); the downloaded file is kept locally at `data/Online Retail.xlsx` and is not committed.
- `data/Online Retail.xlsx`: local input workbook (541,909 invoice lines in the verified copy).

## Prerequisites and configuration

Windows PowerShell instructions below assume JDK 21, sbt 1.10.3, Scala 2.13 (managed by sbt), Apache Spark 4.2.0, Docker Desktop with Compose, and Node.js 20.9 or later. Set `JAVA_HOME`, `SPARK_HOME`, and `PATH` for Java, sbt, Spark, Docker, and Node. The workbook is distributed by UCI under CC BY 4.0; the download script stores it locally and does not add it to Git.

Defaults can be overridden through environment variables:

| Variable | Default | Purpose |
| --- | --- | --- |
| `PRODUCER_RATE` | `100` | Producer target records per second |
| `KAFKA_TOPIC` | `retail-transactions` | Kafka topic |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker |
| `SPARK_TRIGGER_INTERVAL` | `5 seconds` | Structured Streaming trigger interval |
| `SPARK_CHECKPOINT_DIR` | `checkpoints/mongo-hourly-sales-v3` | Recovery checkpoint; retain for the same query |
| `SPARK_SHUFFLE_PARTITIONS` | `2` | Local Spark shuffle partitions |
| `MONGODB_URI` | `mongodb://localhost:27017` | MongoDB endpoint |
| `MONGODB_DB` | `retail` | Database name |

The producer's 100/s setting is a configured pacing target, not a measured guarantee. `Producer.scala` reports attempted, Kafka-acknowledged and failed records, elapsed time, achieved acknowledgment rate and remaining records every five seconds. Its separate `paced` mode replays the workbook in 5,000-record batches, waiting 30 seconds between batches by default; it eventually completes and is intended for a slower demonstration, not an endless feed.

## Run the system from the beginning (Windows PowerShell)

The commands below start Kafka and MongoDB, build the Scala jobs, open the dashboard, start Spark, and replay the workbook. Use four PowerShell windows: setup/infrastructure, dashboard, Spark, and producer. Open each window at the project root; the dashboard window changes to `.\dashboard`. Each window has its own environment, so set the same run ID, topic, and database wherever shown. A unique topic, database, and checkpoint isolate this run from old offsets and saved rows.

### 0. Check tools, get the data, and build

Install/configure JDK 21, sbt 1.10.3, Apache Spark 4.2.0, Docker Desktop with Compose, and Node.js 20.9 or later. Set JAVA_HOME, SPARK_HOME, and PATH so the commands below are available. In PowerShell window 1:

~~~powershell
Set-Location .
java -version
sbt --version
docker compose version
node --version
npm --version
if (-not (Test-Path '.\data\Online Retail.xlsx')) { .\scripts\download-data.ps1 }
Test-Path '.\data\Online Retail.xlsx'
Test-Path "$env:SPARK_HOME\bin\spark-submit.cmd"
sbt package
$jar = '.\target\scala-2.13\ecommerce-sales-analysis_2.13-0.1.0-SNAPSHOT.jar'
~~~

The last two Test-Path checks should return True. The workbook contains 541,909 source rows. A full replay takes about 95 minutes at the default 100 records/second target; the 5,000-row demo below is quicker and still shows live updates.

### 1. Start Kafka and MongoDB; create an isolated run

In window 1, start the containers and define a run ID. Use demo01 for the commands in this guide. For another independent replay, use a new ID everywhere, such as demo02.

~~~powershell
docker compose -f .\docker-compose.yml -f .\docker-compose.mongo.yml up -d
docker compose -f .\docker-compose.yml -f .\docker-compose.mongo.yml ps
$runId = 'demo01'
$env:KAFKA_TOPIC = "retail-transactions-$runId"
$env:MONGODB_DB = "retail_$runId"
$projectPath = (Get-Location).Path.Replace('\', '/')
$env:SPARK_CHECKPOINT_DIR = "file:///$projectPath/checkpoints/$runId"
~~~

Create the run's Kafka topic and MongoDB indexes:

~~~powershell
docker compose -f .\docker-compose.yml -f .\docker-compose.mongo.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $env:KAFKA_TOPIC --partitions 1 --replication-factor 1
docker compose -f .\docker-compose.yml -f .\docker-compose.mongo.yml exec -T mongodb mongosh --quiet --eval 'const d = db.getSiblingDB("retail_demo01"); d.hourly_sales.createIndex({ WindowStart: 1, WindowEnd: 1, Country: 1 }, { unique: true, name: "uniq_window_country" }); d.daily_analytics.createIndex({ Country: 1, Date: 1 }, { unique: true, name: "uniq_country_date" }); d.hll_benchmark.createIndex({ Dataset: 1 }, { unique: true, name: "uniq_dataset" }); d.pipeline_metrics.createIndex({ component: 1 }, { unique: true, name: "uniq_metrics_component" });'
~~~

Wait until Kafka and MongoDB are healthy in the ps output before creating the topic and indexes. The database name in the mongosh command must match MONGODB_DB. If you choose a different run ID, replace retail_demo01 in that command with the matching database name. These steps keep existing Docker volumes and data intact while creating a clean namespace for this run.

### 2. Start the dashboard

In PowerShell window 2:

~~~powershell
Set-Location .\dashboard
if (-not (Test-Path .env.local)) { Copy-Item .env.example .env.local }
notepad .env.local
~~~

Keep MONGODB_URI=mongodb://localhost:27017 and set the database to the same value used above:

~~~text
MONGODB_URI=mongodb://localhost:27017
MONGODB_DB=retail_demo01
~~~

Save .env.local, then run:

~~~powershell
npm ci
npm run dev
~~~

Open http://localhost:3000 and leave this window running. If Next.js was already running before you changed .env.local, stop it with Ctrl+C and restart it to load the new setting.

### 3. Start Spark before sending events

In PowerShell window 3, from the repository root, set the same run values and start Spark:

~~~powershell
Set-Location .
$runId = 'demo01'
$env:KAFKA_TOPIC = "retail-transactions-$runId"
$env:KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
$env:MONGODB_URI = 'mongodb://localhost:27017'
$env:MONGODB_DB = "retail_$runId"
$projectPath = (Get-Location).Path.Replace('\', '/')
$env:SPARK_CHECKPOINT_DIR = "file:///$projectPath/checkpoints/$runId"
$jar = '.\target\scala-2.13\ecommerce-sales-analysis_2.13-0.1.0-SNAPSHOT.jar'
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class MongoHourlySales --packages 'org.mongodb.spark:mongo-spark-connector_2.13:11.1.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0' $jar stream
~~~

Leave Spark running. It reads the Kafka topic on a five-second trigger and upserts hourly aggregates into MongoDB. Its console should show Spark Progress after the stream starts.

### 4. Start the producer and watch live data

In PowerShell window 4, set the same topic and database. This example sends 5,000 rows at 100 rows/second:

~~~powershell
Set-Location .
$runId = 'demo01'
$env:KAFKA_TOPIC = "retail-transactions-$runId"
$env:KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
$env:MONGODB_URI = 'mongodb://localhost:27017'
$env:MONGODB_DB = "retail_$runId"
$jar = '.\target\scala-2.13\ecommerce-sales-analysis_2.13-0.1.0-SNAPSHOT.jar'
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class Producer --packages 'org.apache.poi:poi-ooxml:6.0.0,org.apache.kafka:kafka-clients:4.4.0,org.mongodb:mongodb-driver-sync:5.1.4' $jar 100 5000
~~~

While rows arrive, the producer reports progress, Spark consumes them, and the dashboard polls MongoDB every five seconds. The charts follow the UTC day most recently updated by Spark; displayed hours are the historical invoice times from the workbook. To replay all 541,909 rows instead, run the same command without 100 5000 (just $jar); the verified full run took about 95 minutes.

For a complete run, wait until the producer finishes and Spark catches up. The producer's acknowledged count should equal the rows sent; Spark's total input rows should match that count for this newly created topic/checkpoint, and Kafka backlog should reach zero. Zero backlog means Spark reached the topic's current end offset. It does not, by itself, prove that an old or reused topic/checkpoint contained the entire source file.

The dashboard marks Spark stale when it has not received a telemetry update for more than 30 seconds. Once input is idle, the last count can remain visible while that freshness label changes; it does not reset the count. Hourly results remain stored in MongoDB.

### Optional batch analytics after the full replay

After all rows are processed, these optional jobs write daily analytics and run the HLL++ benchmark. Set the same database in this PowerShell window:

~~~powershell
Set-Location .
$runId = 'demo01'
$env:MONGODB_URI = 'mongodb://localhost:27017'
$env:MONGODB_DB = "retail_$runId"
$jar = '.\target\scala-2.13\ecommerce-sales-analysis_2.13-0.1.0-SNAPSHOT.jar'
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class BatchAnalytics --packages 'org.mongodb.spark:mongo-spark-connector_2.13:11.1.0' $jar
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class HLLBenchmark --packages 'org.mongodb.spark:mongo-spark-connector_2.13:11.1.0,org.apache.poi:poi-ooxml:6.0.0,org.apache.kafka:kafka-clients:4.4.0' $jar
~~~

Run persisted daily-results validation from the repository root with `sbt "Test / runMain BatchAnalyticsValidation"`. It reads `MONGODB_URI` and `MONGODB_DB` and does not write to MongoDB.

### Stop and run again

Press Ctrl+C in the producer, Spark, and dashboard windows. Stop containers with:

~~~powershell
docker compose -f .\docker-compose.yml -f .\docker-compose.mongo.yml down
~~~

This preserves Kafka and MongoDB volumes. To start a new independent replay without deleting saved data, choose a new run ID and repeat the topic creation, MongoDB index, dashboard database, and checkpoint setup with that ID in every window. To resume the same interrupted stream, keep its checkpoint and topic. Never run two Spark processes against the same checkpoint. Avoid docker compose down -v unless you intentionally want to delete all persisted Kafka and MongoDB data.

## Tests

Build the application with `sbt package`. Standalone Scala checks are under `src/test/scala`, so they are excluded from the application JAR. Compile and run them from the repository root:

```powershell
sbt "Test / compile"
$classes = @('ProducerJsonTest','ExcelReaderTest','RetailCleaningTest','RetailEventTimeTest','RetailWindowAggregationTest','RetailRecoveryTest','BatchAnalyticsValidation')
foreach ($class in $classes) {
  sbt "Test / runMain $class"
  if ($LASTEXITCODE -ne 0) { throw "$class failed" }
}
```

`ExcelReaderTest` needs the local workbook. `BatchAnalyticsValidation` needs MongoDB reachable at the configured URI/database. The other checks use local Spark sessions, temporary files, or serialization only.

From `dashboard/`, run `npm test`, `npm run lint`, and `npm run build`.

## Verified results and limitations

The recorded full run used the actual 541,909-row workbook in an isolated topic/database/checkpoint: 541,909 attempted and acknowledged, zero producer delivery failures, 5,688.207 seconds overall, 95.27 acknowledged records/s (4.73% below target). Spark consumed through offset 541,909, drained backlog to zero, and stored 4,566 hourly summaries. Independent workbook aggregation matched every hourly key and sales/count totals. `BatchAnalytics` stored 1,554 daily rows; validation checked 38 countries and 1,554 country/date combinations with zero mismatch, missing, duplicate or absolute sales difference.

Across 157 active full-run progress samples, Spark averaged 254.53 processed rows/s (range 108.58–357.78); 30 samples were below 200/s. Average execution duration was 1,996 ms (1,350–4,089 ms), with observed backlog 130–358 and final backlog zero. This shows the stream kept up with the actual ~95.5/s producer in that run; it does not establish that 200/s was sustained in every batch or in a separate capacity test. Container/JVM resource profiling was unavailable.

The full-input HLL++ benchmark (530,104 cleaned lines) measured exact count mean 268.58 ms and 17.25 MB task execution memory versus HLL++ mean 250.75 ms and 8.25 MB; mean relative error was 0.2326%. Memory is Spark task execution peak, not JVM/process peak. The runtime difference is small and within run-to-run variation; the memory reduction is clearer.

Kafka outage accounting and Mongo write failure/recovery were tested on isolated resources. The old-event replay test was beyond the 10-minute watermark and therefore does not prove unlimited replay deduplication. Windows also showed that starting two stream processes on one checkpoint can collide; ensure the prior Java child process has exited before restart. Local Compose uses a single PLAINTEXT broker and unauthenticated MongoDB; this setup is for coursework, not production deployment.

See [the consolidated final validation report](FINAL_END_TO_END_TEST_REPORT.md) for detailed commands, benchmark sizes, reliability scenarios, and status.
