// Creates the "retail" database, its collections, and their unique indexes.
//
// The official mongo image runs this file once, on the first start with an
// empty data volume. It is safe to run again on an existing database:
//   docker compose -f docker-compose.yml -f docker-compose.mongo.yml exec mongodb mongosh /docker-entrypoint-initdb.d/01-indexes.js
//
// Why unique indexes: Spark can write the same micro-batch more than once
// (for example after a retry or a restart from a checkpoint). Writers must
// upsert by the key below, and the unique index guarantees that one key
// never appears twice, so totals on the dashboard are never double counted.

const retail = db.getSiblingDB("retail");

// Creates a collection only if it does not exist yet, so the script can be re-run.
function ensureCollection(name) {
  if (!retail.getCollectionNames().includes(name)) retail.createCollection(name);
}

// Hourly sales per country, written by the Spark Structured Streaming job.
// Fields: WindowStart, WindowEnd, Country, HourlyTotalSales (Decimal128),
//         TransactionCount, EstimatedCustomers (HyperLogLog++).
ensureCollection("hourly_sales");
retail.hourly_sales.createIndex(
  { WindowStart: 1, WindowEnd: 1, Country: 1 },
  { unique: true, name: "uniq_window_country" }
);

// Daily country totals written by BatchAnalytics and read by the dashboard.
ensureCollection("daily_analytics");
retail.daily_analytics.createIndex(
  { Country: 1, Date: 1 },
  { unique: true, name: "uniq_country_date" }
);

// HyperLogLog++ vs exact countDistinct benchmark results, one row per dataset size.
// Fields include per-run timing arrays, averages/ranges, estimated/exact grouped
// counts, maximum Spark task execution memory, and relative error statistics.
ensureCollection("hll_benchmark");
retail.hll_benchmark.createIndex(
  { Dataset: 1 },
  { unique: true, name: "uniq_dataset" }
);

// Latest producer/Spark progress snapshots; each writer replaces its own _id.
ensureCollection("pipeline_metrics");
retail.pipeline_metrics.createIndex({ component: 1 }, { unique: true, name: "uniq_metrics_component" });

print("retail: collections and unique indexes created");
