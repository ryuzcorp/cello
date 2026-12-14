// Modified by Ryuz Corp (Cello): cross-isolate service RPC disposal fixture.
import { WorkerEntrypoint } from "cloudflare:workers";

const SCHEMA = `
CREATE TABLE IF NOT EXISTS log (k TEXT PRIMARY KEY, v TEXT);
`;

const put = async (db, key, value) => {
  await db
    .prepare("INSERT OR REPLACE INTO log (k, v) VALUES (?, ?)")
    .bind(key, value)
    .run();
};

export default class CalleeService extends WorkerEntrypoint {
  async slow(id, ms = 600) {
    const db = this.env.DB;
    await db.exec(SCHEMA);
    await put(db, "start", id);
    await new Promise((resolve) => setTimeout(resolve, ms));
    await put(db, "after", id);
    return "done";
  }
}
