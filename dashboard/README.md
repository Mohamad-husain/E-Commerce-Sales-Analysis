# Sales Dashboard

A Next.js dashboard for the E-Commerce Sales Analysis pipeline. It reads the hourly sales that Spark writes to MongoDB and shows:

- **KPI cards**: total sales, peak hour and top country for the selected day. Total sales and top country come from the Spark SQL daily analytics (`daily_analytics`); the peak hour comes from the hourly rows.
- **Hourly sales**: total sales of all countries per hour, with the peak hour marked.
- **Estimated customers by country**: distinct customers per hour estimated with HyperLogLog++, for the six most active countries, with an option to exclude the United Kingdom.
- **HyperLogLog++ vs exact count**: relative error, peak execution memory and runtime from the `hll_benchmark` collection.

All times are UTC, matching the Spark job. Sales are in pounds sterling, the currency of the UCI Online Retail dataset. In streaming mode, Spark upserts partial hourly totals every 30 seconds and the page refreshes on the same interval, so incoming records appear without reloading.

## Requirements

- Everything in the [project README](../README.md): JDK 21, sbt 1.10.3, Spark 4.2.0 and Docker Desktop.
- **Node.js 20.9 or later** for the dashboard.
- The dataset at `data/Online Retail.xlsx`.

> **MongoDB installed on Windows?** If a `MongoDB` Windows service is running, it also listens on `localhost:27017`, and Spark writes to it instead of the Docker container. Check with `Get-Service MongoDB`. If it shows `Running`, stop it in an **administrator** PowerShell:
>
> ```powershell
> Stop-Service MongoDB
> Set-Service MongoDB -StartupType Manual
> ```

## Run everything

Run these commands in PowerShell from the **project root** unless a step says otherwise.

### 1. Start Kafka and MongoDB

```powershell
docker compose -f docker-compose.yml -f docker-compose.mongo.yml up -d
docker compose -f docker-compose.yml -f docker-compose.mongo.yml ps
```

Wait until `kafka` and `mongodb` show `(healthy)`. On the first start, `mongo/init/01-indexes.js` creates the `retail` database, its collections and their unique indexes.

### 2. Build the Spark jobs

```powershell
sbt package
$jar = '.\target\scala-2.13\ecommerce-sales-analysis_2.13-0.1.0-SNAPSHOT.jar'
```

### 3. Load hourly sales into MongoDB

Choose one of the two modes of `MongoHourlySales`.

**Batch** reads the whole Excel file once. It takes a few minutes and writes every hour, including the last hours of the dataset:

```powershell
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class MongoHourlySales --master "local[2]" `
  --packages "org.mongodb.spark:mongo-spark-connector_2.13:11.1.0,org.apache.poi:poi-ooxml:6.0.0,org.apache.kafka:kafka-clients:4.4.0" `
  $jar batch
```

The last line of the output should be `Upserted 4566 hourly rows into retail.hourly_sales`.

**Stream** reads the Kafka topic and upserts the current partial hourly totals every 30 seconds. Start it in its own PowerShell window and leave it running:

```powershell
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class MongoHourlySales --master "local[2]" `
  --packages "org.mongodb.spark:mongo-spark-connector_2.13:11.1.0,org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.0" `
  $jar stream
```

Then replay the dataset into Kafka from a second window, sending 5,000 records every 30 seconds:

```powershell
& "$env:SPARK_HOME\bin\spark-submit.cmd" --class Producer --master "local[2]" `
  --packages "org.apache.poi:poi-ooxml:6.0.0,org.apache.kafka:kafka-clients:4.4.0" `
  $jar paced 5000 30
```

The producer sends the first batch immediately, then starts each next batch 30 seconds later. The stream keeps its progress in `checkpoints/mongo-hourly-sales`. Hourly rows update as records arrive; the last event-time windows remain available as partial totals when the finite replay ends.

#### Reset before a fresh live demo

The stream resumes from its checkpoint, and Kafka keeps every message the producer sent, so replaying the same rows again would count them twice. To show the dashboard filling up from nothing, stop the stream (`Ctrl+C`) and reset both:

```powershell
Remove-Item -Recurse -Force checkpoints\mongo-hourly-sales
docker compose -f docker-compose.yml -f docker-compose.mongo.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic retail-transactions
docker compose -f docker-compose.yml -f docker-compose.mongo.yml up -d kafka-topic-init
docker compose -f docker-compose.yml -f docker-compose.mongo.yml exec -T mongodb mongosh retail --quiet --eval "db.hourly_sales.deleteMany({})"
```

Then start the stream and the producer again. After the demo, run the batch mode to load every hour again.

### 4. Start the dashboard

From the `dashboard` folder:

```powershell
npm install
Copy-Item .env.example .env.local
npm run dev
```

Open http://localhost:3000.

## Check the data

```powershell
docker compose -f docker-compose.yml -f docker-compose.mongo.yml exec -T mongodb mongosh retail --quiet --eval "db.hourly_sales.countDocuments()"
```

After a full batch load the count is `4566`. Running the batch again keeps it at `4566`: the job replaces each document with the same `WindowStart`, `WindowEnd` and `Country`, and the unique index rejects duplicates.

## MongoDB data contract

Database `retail` at `mongodb://localhost:27017`.

**`hourly_sales`**: written by `MongoHourlySales`, read by the dashboard and `BatchAnalytics`. One document per country per hour.

| Field | Type | Meaning |
| --- | --- | --- |
| `WindowStart` | Date (UTC) | Start of the hour, inclusive |
| `WindowEnd` | Date (UTC) | End of the hour, exclusive |
| `Country` | String | Customer country |
| `HourlyTotalSales` | Decimal128 | Sum of `Quantity * UnitPrice` for accepted lines |
| `TransactionCount` | Long | Number of accepted invoice lines |
| `EstimatedCustomers` | Long | Distinct `CustomerID`s, HyperLogLog++ with 5% relative standard deviation |

Unique index: `{ WindowStart: 1, WindowEnd: 1, Country: 1 }`.

**`daily_analytics`**: written by the Spark SQL batch job, read by the Total Sales and Top Country KPI cards. One document per country per day.

| Field | Type | Meaning |
| --- | --- | --- |
| `Country` | String | Customer country |
| `Date` | String (`yyyy-MM-dd`) | The day |
| `DailyTotalSales` | Decimal128 | Sum of the country's hourly sales that day |

If a day has no documents here, or its totals no longer match `hourly_sales` (for example, the stream wrote more hours after the batch ran), the cards use totals calculated from the hourly rows and say so under the cards. Run the batch job again to bring them back in line.

**`hll_benchmark`**: one document per input size, read by the benchmark table.

| Field | Type |
| --- | --- |
| `Dataset` | String: `10000`, `50000`, `100000` or `Full` |
| `Records` | Number |
| `ExactTimeMs`, `HllTimeMs` | Number |
| `ExactPeakMemoryMB`, `HllPeakMemoryMB` | Number |
| `MeanRelativeErrorPct` | Number |

Unique index: `{ Dataset: 1 }`.

## API

| Route | Returns |
| --- | --- |
| `GET /api/days` | Days that have sales, as `YYYY-MM-DD` strings |
| `GET /api/hourly?day=YYYY-MM-DD` | Hourly rows for that UTC day. A malformed day returns `400`. |
| `GET /api/daily?day=YYYY-MM-DD` | Spark SQL daily totals per country for that day (`[]` when none). A malformed day returns `400`. |
| `GET /api/benchmark` | Benchmark rows |

When MongoDB is not reachable, every route returns `503` with `{"error":"Database unavailable"}`, and the page shows that message.

## Tests

```powershell
npm test
```

## Troubleshooting

| Symptom | Cause and fix |
| --- | --- |
| Spark prints `Upserted ...`, but the count in Docker is `0` | A MongoDB Windows service owns `localhost:27017`. Stop it (see Requirements). |
| `ERROR ShutdownHookManager ... Failed to delete: C:\Users\...\AppData\Local\Temp` | Spark on Windows cannot delete its temporary folder on exit. The job itself succeeded. |
| `ClassNotFoundException: org.apache.kafka.clients.producer.Callback` | `kafka-clients` is missing from `--packages` in the batch command. |
| `Module not found: Can't resolve 'recharts'` | Run `npm install` in the `dashboard` folder. |
| `ServerAlreadyBootingException` from sbt | Use `sbt "-Dsbt.server.forcestart=true" "-Dsbt.server.autostart=false" package`. |
