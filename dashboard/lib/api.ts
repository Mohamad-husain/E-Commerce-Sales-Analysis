import { connection } from "next/server";
import { isDatabaseDown } from "./queries";

/**
 * Runs a database read for a GET route and turns it into a JSON response.
 *
 * `connection()` makes the route run on every request, so the dashboard always
 * shows what Spark has written so far (no build-time snapshot).
 * A MongoDB connection failure becomes 503 with a readable message.
 */
export async function jsonFromDb<T>(read: () => Promise<T>): Promise<Response> {
  await connection();
  try {
    return Response.json(await read());
  } catch (error) {
    if (isDatabaseDown(error)) {
      return Response.json({ error: "Database unavailable" }, { status: 503 });
    }
    console.error(error);
    return Response.json({ error: "Unexpected server error" }, { status: 500 });
  }
}
