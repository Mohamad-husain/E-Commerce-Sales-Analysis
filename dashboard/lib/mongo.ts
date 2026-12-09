import { MongoClient, type Db } from "mongodb";

// Connection settings come from .env.local (see .env.example).
// The defaults match docker-compose.mongo.yml.
const uri = process.env.MONGODB_URI ?? "mongodb://localhost:27017";
const dbName = process.env.MONGODB_DB ?? "retail";

// Keep one client for the whole server process. In development, Next.js
// reloads modules on every change, so the client is stored on globalThis
// to avoid opening a new connection pool after each edit.
const globalForMongo = globalThis as typeof globalThis & {
  mongoClientPromise?: Promise<MongoClient>;
};

function getClient(): Promise<MongoClient> {
  if (!globalForMongo.mongoClientPromise) {
    const client = new MongoClient(uri, {
      // Fail fast when MongoDB is not running, instead of waiting 30 seconds.
      serverSelectionTimeoutMS: 3000,
    });
    globalForMongo.mongoClientPromise = client.connect().catch((error: unknown) => {
      // Forget the failed attempt so the next request can try again.
      globalForMongo.mongoClientPromise = undefined;
      throw error;
    });
  }
  return globalForMongo.mongoClientPromise;
}

export async function getDb(): Promise<Db> {
  return (await getClient()).db(dbName);
}

/** Closes the shared client. Used by command-line scripts when they finish. */
export async function closeDb(): Promise<void> {
  const pending = globalForMongo.mongoClientPromise;
  globalForMongo.mongoClientPromise = undefined;
  if (pending) await (await pending).close();
}
