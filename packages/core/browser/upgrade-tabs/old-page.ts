/** The tab of an app still on 0.20.1, the published package under an alias (root package.json). */
import { MinnowDatabaseClient } from "minnowdb-0-20-1/client";
import { failure, runTab } from "./page.js";

declare const BUILD: string;
declare const WORKER_URL: string;
let db: MinnowDatabaseClient;
const text = (value: string) => `'${value}'`;

runTab({
  build: BUILD,
  async open(config, emit) {
    db = new MinnowDatabaseClient(
      () => {
        emit("start", { url: WORKER_URL });
        return new Worker(WORKER_URL, { type: "module" });
      },
      {
        store: { kind: config.store, name: config.db },
        whenSuperseded: config.whenSuperseded ?? "reload",
        onSuperseded: ({ reloading }) => emit("superseded", { reloading }),
        onWorkerError: ({ context, error }) => emit("error", failure(`worker: ${context}`, error)),
      },
    );
    await db.ready();
    await db.execute("CREATE TABLE IF NOT EXISTS log (id TEXT NOT NULL)");
  },
  read: () => db.query("SELECT COUNT(*) AS c FROM log"),
  insert: (id) => db.execute(`INSERT INTO log (id) VALUES (${text(id)})`),
  transaction: ([first, second], pause) =>
    db.write(async (session) => {
      await session.execute(`INSERT INTO log (id) VALUES (${text(first)})`);
      await pause();
      await session.execute(`INSERT INTO log (id) VALUES (${text(second)})`);
    }),
  ids: async () => (await db.query("SELECT id FROM log")).rows.map((row) => String(row.id)),
});
