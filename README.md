# E-Commerce Sales Analysis

**Big Data Engineering Project | Team T18**

An end-to-end retail analytics pipeline that replays real transaction data, processes it with Apache Spark Structured Streaming, persists hourly and daily aggregates in MongoDB, and visualizes the results through a live Next.js dashboard.

The project uses the [UCI Online Retail dataset](https://archive.ics.uci.edu/dataset/352/online%2Bretail), containing **541,909 invoice lines** in the verified workbook.

## Features

- Replay Excel transaction records as JSON events through Apache Kafka.
- Clean, validate, and deduplicate transaction events using Spark Structured Streaming.
- Aggregate gross sales, returns, and estimated distinct purchasing customers by country and UTC event-time hour.
- Persist hourly aggregates in MongoDB and compute daily country analytics using Spark SQL.
- Monitor live sales, customer counts, and pipeline metrics through a Next.js dashboard.
- Compare exact distinct counts with HyperLogLog++ (HLL++) in terms of runtime, memory, and estimation error.
- Support checkpoint-based recovery and isolated demonstration runs.

## Architecture

```mermaid
flowchart TD
    A["UCI Online Retail<br/>Excel Workbook"] --> B["Scala Producer<br/>Apache POI"]
    B -->|"JSON Events"| C["Apache Kafka"]
    C --> D["Spark Structured Streaming"]
    D --> E["MongoDB<br/>hourly_sales"]
    E --> F["Spark SQL<br/>BatchAnalytics"]
    F --> G["MongoDB<br/>daily_analytics"]
    E --> H["Next.js Dashboard"]
    G --> H
    D --> I["MongoDB<br/>pipeline_metrics"]
    B --> I
    I --> H
```

| Layer | Technology | Responsibility |
| --- | --- | --- |
| Data ingestion | Scala, Apache POI | Read the workbook, serialize events, and control the replay rate |
| Messaging | Apache Kafka | Deliver transaction events to the streaming application |
| Stream processing | Spark Structured Streaming | Validate, deduplicate, and aggregate events |
| Storage | MongoDB | Store hourly summaries, daily analytics, and pipeline metrics |
| Batch processing | Spark SQL | Calculate and validate daily country-level analytics |
| Visualization | Next.js | Display stored results and pipeline metrics |

### Stream processing

- **Event time:** Historical invoice timestamps from the workbook, interpreted in UTC.
- **Window size:** One-hour windows grouped by country.
- **Watermark:** 10 minutes.
- **Trigger:** 5 seconds by default; micro-batches are not capped at 200 rows.
- **Customer counting:** `approx_count_distinct` with relative standard deviation (RSD) of 0.05.
- **Persistence:** Upserts replace the current aggregate for each logical hourly key in MongoDB.

The dashboard polls MongoDB-backed APIs every five seconds, follows the UTC day most recently updated by Spark, and rolls up the selected day's hourly aggregates into live daily country totals. The batch job separately persists and validates the full daily SQL results.

### Sales calculations

| Metric | Definition |
| --- | --- |
| Gross sales | Sum of `Quantity × UnitPrice` for valid positive-quantity lines |
| Returns | Amount and count of valid negative-quantity lines with positive prices, tracked separately |
| Purchasing customers | Estimated distinct customers from purchasing lines |

Invoices beginning with `C` (case-insensitive) are excluded as cancellations. Zero quantities and invalid or nonpositive prices are rejected. Returns do not reduce gross sales or purchasing customer counts.

The verified workbook contains 9,288 canceled negative-quantity lines and 1,336 other negative-quantity lines with missing or nonpositive prices. Therefore, valid priced returns totaled zero. Net sales are not reported because the dataset does not reliably link returns to their original sales.

## Project structure

```text
.
├── src/
│   ├── main/scala/
│   │   ├── Producer.scala
│   │   ├── ExcelReader.scala
│   │   ├── RetailStreaming.scala
│   │   ├── MongoHourlySales.scala
│   │   ├── BatchAnalytics.scala
│   │   ├── HLLBenchmark.scala
│   │   └── PeakMemoryListener.scala
│   └── test/scala/
├── dashboard/
├── data/
│   └── Online Retail.xlsx        # Downloaded locally; not committed
├── mongo/init/
│   └── 01-indexes.js
├── scripts/
│   └── download-data.ps1
├── docker-compose.yml
├── docker-compose.mongo.yml
└── FINAL_END_TO_END_TEST_REPORT.md
```

## Prerequisites

The following setup instructions target **Windows PowerShell**.

| Tool | Version |
| --- | --- |
| Java JDK | 21 |
| sbt | 1.10.3 |
| Scala | 2.13 (managed by sbt) |
| Apache Spark | 4.2.0 |
| Docker Desktop | With Docker Compose |
| Node.js | 20.9 or later |

Set `JAVA_HOME`, `SPARK_HOME`, and `PATH` so Java, sbt, Spark, Docker, and Node.js are available.

### Environment variables

| Variable | Default | Description |
| --- | --- | --- |
| `PRODUCER_RATE` | `100` | Target records per second |
| `KAFKA_TOPIC` | `retail-transactions` | Transaction topic |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker |
| `SPARK_TRIGGER_INTERVAL` | `5 seconds` | Streaming trigger interval |
| `SPARK_CHECKPOINT_DIR` | `checkpoints/mongo-hourly-sales-v3` | Streaming recovery checkpoint |
| `SPARK_SHUFFLE_PARTITIONS` | `2` | Local Spark shuffle partitions |
| `MONGODB_URI` | `mongodb://localhost:27017` | MongoDB connection URI |
| `MONGODB_DB` | `retail` | MongoDB database name |

## Getting started

Use four PowerShell windows, initially opened at the project root. The example uses the run ID `demo01` to isolate its Kafka topic, MongoDB database, and Spark checkpoint from earlier runs.

### 1. Prepare the project (Window 1)

Verify the installed tools, download the dataset if needed, and build the Scala application:

```powershell
java -version
sbt --version
docker compose version
node --version
npm --version

if (-not (Test-Path '.\data\Online Retail.xlsx')) {
    .\scripts\download-data.ps1
}

Test-Path '.\data\Online Retail.xlsx'
Test-Path "$env:SPARK_HOME\bin\spark-submit.cmd"

sbt package
```

Both `Test-Path` commands should return `True`. The download script keeps the workbook locally under `data/`.

### 2. Start Kafka and MongoDB (Window 1)

```powershell
docker compose -f .\docker-compose.yml -f .\docker-compose.mongo.yml up -d
docker compose -f .\docker-compose.yml -f .\docker-compose.mongo.yml ps
```

Wait until both services are healthy.

**Run configuration:** Copy the following block into Window 1 now, and into Windows 3 and 4 before starting Spark and the producer. Use the same run ID in every window.

```powershell
$runId = 'demo01'

$env:KAFKA_TOPIC = "retail-transactions-$runId"
$env:KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
$env:MONGODB_URI = 'mongodb://localhost:27017'
$env:MONGODB_DB = "retail_$runId"

$projectPath = (Get-Location).Path.Replace('\', '/')
$env:SPARK_CHECKPOINT_DIR = "file:///$projectPath/checkpoints/$runId"

$jar = '.\target\scala-2.13\ecommerce-sales-analysis_2.13-0.1.0-SNAPSHOT.jar'
```

Create the isolated topic:

```powershell
docker compose -f .\docker-compose.yml -f .\docker-compose.mongo.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $env:KAFKA_TOPIC --partitions 1 --replication-factor 1
```

Create the MongoDB indexes:

```powershell
docker compose -f .\docker-compose.yml -f .\docker-compose.mongo.yml exec -T mongodb mongosh --quiet --eval 'const d = db.getSiblingDB("retail_demo01"); d.hourly_sales.createIndex({ WindowStart: 1, WindowEnd: 1, Country: 1 }, { unique: true, name: "uniq_window_country" }); d.daily_analytics.createIndex({ Country: 1, Date: 1 }, { unique: true, name: "uniq_country_date" }); d.hll_benchmark.createIndex({ Dataset: 1 }, { unique: true, name: "uniq_dataset" }); d.pipeline_metrics.createIndex({ component: 1 }, { unique: true, name: "uniq_metrics_component" });'
```

If using a different run ID, replace `retail_demo01` in the index command with the corresponding database name.

### 3. Launch the dashboard (Window 2)

```powershell
Set-Location .\dashboard

if (-not (Test-Path .env.local)) {
    Copy-Item .env.example .env.local
}

notepad .env.local
```

Configure the dashboard to use the same MongoDB database:

```dotenv
MONGODB_URI=mongodb://localhost:27017
MONGODB_DB=retail_demo01
```

Save the file, then run:

```powershell
npm ci
npm run dev
```

Open **http://localhost:3000** and leave this window running. Restart Next.js after changing `.env.local`.

### 4. Start the streaming application (Window 3)

From the project root, paste the **Run configuration** block from Step 2, then run:

```powershell
& "$env:SPARK_HOME\bin\spark-submit.cmd" `
    --class MongoHourlySales `
    --packages 'org.mongodb.spark:mongo-spark-connector_2.13:11.1.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0' `
    $jar stream
```

Wait for Spark to start and leave the process running before beginning the replay.

### 5. Start the producer (Window 4)

From the project root, paste the **Run configuration** block from Step 2.

**Quick demonstration:** Replay 5,000 rows at a target rate of 100 records per second.

```powershell
& "$env:SPARK_HOME\bin\spark-submit.cmd" `
    --class Producer `
    --packages 'org.apache.poi:poi-ooxml:6.0.0,org.apache.kafka:kafka-clients:4.4.0,org.mongodb:mongodb-driver-sync:5.1.4' `
    $jar 100 5000
```

**Full replay:** For an independent full-run evaluation, use the same command without the final `100 5000` arguments, preferably with a new run ID. The verified full replay took approximately 95 minutes.

During the replay:

- The producer reports attempted, Kafka-acknowledged, and failed records, along with elapsed time, achieved acknowledgment rate, and remaining records every five seconds.
- Spark consumes events and updates the MongoDB hourly summaries.
- The dashboard refreshes every five seconds.

The configured 100 records/s is a pacing target, not a guaranteed achieved rate. The producer also supports a separate `paced` demonstration mode that sends 5,000-record batches with a 30-second pause by default; it stops after replaying the workbook.

**Expected completion:** The acknowledged count should match the number of rows sent, Spark's total input rows should match that count for a fresh topic/checkpoint, and Kafka backlog should reach zero. Zero backlog alone does not establish that an old or reused topic contains the entire workbook.

> Dashboard hours represent historical invoice event times, not the computer's current clock hour. Spark telemetry is marked stale after 30 seconds without a new update; the last count and stored aggregates remain available.

### 6. Run batch analytics and the HLL++ benchmark

For full project evaluation, wait until ingestion completes and Spark catches up. Open PowerShell at the project root and paste the same **Run configuration** block.

```powershell
& "$env:SPARK_HOME\bin\spark-submit.cmd" `
    --class BatchAnalytics `
    --packages 'org.mongodb.spark:mongo-spark-connector_2.13:11.1.0' `
    $jar

& "$env:SPARK_HOME\bin\spark-submit.cmd" `
    --class HLLBenchmark `
    --packages 'org.mongodb.spark:mongo-spark-connector_2.13:11.1.0,org.apache.poi:poi-ooxml:6.0.0,org.apache.kafka:kafka-clients:4.4.0' `
    $jar
```

Validate the persisted daily analytics without writing to MongoDB:

```powershell
sbt "Test / runMain BatchAnalyticsValidation"
```

## Testing

The standalone Scala tests are compiled and executed separately; they are not included in the application JAR.

From the project root, run:

```powershell
sbt "Test / compile"

$classes = @(
    'ProducerJsonTest',
    'ExcelReaderTest',
    'RetailCleaningTest',
    'RetailEventTimeTest',
    'RetailWindowAggregationTest',
    'RetailRecoveryTest',
    'BatchAnalyticsValidation'
)

foreach ($class in $classes) {
    sbt "Test / runMain $class"
    if ($LASTEXITCODE -ne 0) {
        throw "$class failed"
    }
}
```

`ExcelReaderTest` requires the local workbook. `BatchAnalyticsValidation` requires MongoDB and the populated daily analytics in the configured database.

Run dashboard checks from the `dashboard/` directory:

```powershell
npm test
npm run lint
npm run build
```

## Recorded validation results

The following results are from the recorded full-workbook run using an isolated Kafka topic, MongoDB database, and Spark checkpoint.

### End-to-end validation

| Metric | Recorded result |
| --- | ---: |
| Source invoice lines | 541,909 |
| Kafka-acknowledged events | 541,909 |
| Producer delivery failures | 0 |
| Full replay duration | 5,688.207 seconds (~95 minutes) |
| Achieved acknowledgment rate | 95.27 records/s |
| Final Kafka backlog | 0 |
| Stored hourly summaries | 4,566 |
| Stored daily country summaries | 1,554 |
| Countries validated | 38 |
| Daily validation mismatches, missing rows, or duplicates | 0 |
| Absolute daily sales difference | 0 |

Independent aggregation of the workbook matched every hourly key and the sales/count totals. Spark consumed through offset 541,909. The producer's achieved rate was 4.73% below its configured target.

### Spark streaming performance

| Metric | Recorded result |
| --- | ---: |
| Active progress samples | 157 |
| Mean processing rate | 254.53 rows/s |
| Observed processing-rate range | 108.58–357.78 rows/s |
| Samples below 200 rows/s | 30 |
| Mean execution duration | 1,996 ms |
| Execution-duration range | 1,350–4,089 ms |
| Observed active backlog | 130–358 |
| Final backlog | 0 |

The observed stream kept up with the actual producer rate. These results do not establish sustained processing above 200 rows/s in every batch or independently tested throughput capacity.

### HyperLogLog++ benchmark

The full-input benchmark used **530,104 cleaned lines**.

| Metric | Exact distinct count | HLL++ |
| --- | ---: | ---: |
| Mean runtime | 268.58 ms | 250.75 ms |
| Mean Spark task execution peak memory | 17.25 MB | 8.25 MB |
| Mean relative estimation error | — | 0.2326% |

HLL++ used approximately **52.2% less measured task execution memory** in this benchmark. The runtime difference was small and within run-to-run variation. The memory metric represents Spark task execution peak memory, not total JVM or process memory.

See the [full end-to-end validation report](FINAL_END_TO_END_TEST_REPORT.md) for detailed commands, benchmark sizes, and reliability scenarios.

## Recovery and limitations

- Event IDs are deterministic workbook row IDs. Spark deduplication is bounded by retained watermark state; replaying with a new checkpoint or outside that state may not suppress duplicate events.
- Kafka producer idempotence covers producer-session retries. MongoDB uses logical-key upserts. The pipeline does not claim end-to-end exactly-once delivery.
- Kafka outage accounting and MongoDB write failure/recovery were tested using isolated resources. The older-event replay test was beyond the 10-minute watermark and does not demonstrate unlimited deduplication.
- Container/JVM resource profiling was unavailable.
- The local Docker Compose environment uses a single PLAINTEXT Kafka broker and unauthenticated MongoDB. It is intended for coursework and local demonstration, not production deployment.

### Stop or restart the system

Press `Ctrl+C` in the producer, Spark, and dashboard windows, then stop the containers:

```powershell
docker compose -f .\docker-compose.yml -f .\docker-compose.mongo.yml down
```

Docker volumes are preserved.

- **Independent replay:** Choose a new run ID, create its topic and indexes, update the dashboard database, and use a new checkpoint.
- **Resume a stream:** Retain its original Kafka topic and checkpoint.
- **Avoid checkpoint conflicts:** Never run two Spark processes against the same checkpoint; ensure the previous Java child process has exited before restarting.
- **Data deletion:** Do not use `docker compose down -v` unless all persisted Kafka and MongoDB data should be removed.

## Dataset attribution

*Online Retail* — UCI Machine Learning Repository.  
[Dataset page](https://archive.ics.uci.edu/dataset/352/online%2Bretail) · CC BY 4.0

The dataset workbook is downloaded locally by the project script and is not included in the repository.

---

**Team T18 — Big Data Engineering**
