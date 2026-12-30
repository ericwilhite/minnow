/** The tab of an app on the MinnowDB built from this repository. */
import { connectWorkerClient } from "@minnowdb/core/client";
import type { MinnowDatabaseClient } from "@minnowdb/core/client";
import { deleteLegacyDatabase } from "@minnowdb/core/storage/auto";
import { runTab } from "./page.js";

declare const BUILD: string;
declare const WORKER_URL: string;
declare const BROKER_URL: string;
declare const APP_VERSION: { readonly appVersion?: number; readonly minAppVersion?: number };
let db: MinnowDatabaseClient | null = null;
let connect: () => MinnowDatabaseClient;
const client = () => {
  if (db === null) throw new Error("the database is not open");
  return db;
};

runTab({
  build: BUILD,
  async open(config, emit) {
    if (config.legacy === "refuse" || config.legacy === "ask") {
      const started = performance.now();
      await deleteLegacyDatabase(config.db, globalThis, { openTabs: config.legacy });
      emit("deleted", { ms: Math.round(performance.now() - started) });
    }
    connect = () =>
      connectWorkerClient({
        database: config.db,
        build: BUILD,
        ...APP_VERSION,
        locks: navigator.locks,
        platform: { mobile: false },
        createOwnerWorker: () => {
          emit("start", { url: WORKER_URL });
          return new Worker(WORKER_URL, { type: "module", name: config.store });
        },
        openBroker: () => new SharedWorker(BROKER_URL, { type: "module" }).port,
        context: () => ({
          kind: "page",
          visible: document.visibilityState === "visible",
          platform: { mobile: false },
          superseded: false,
        }),
        whenSuperseded: config.whenSuperseded ?? "reload",
        onSuperseded: ({ reloading }) => emit("superseded", { reloading }),
      });
    db ??= connect();
    await db.ready();
    await db.execute("CREATE TABLE IF NOT EXISTS log (id TEXT NOT NULL)");
  },
  read: () => client().query("SELECT COUNT(*) AS c FROM log"),
  insert: (id) => client().execute("INSERT INTO log (id) VALUES ($1)", [id]),
  transaction: ([first, second], pause) =>
    client().transaction(async (tx) => {
      await tx.execute("INSERT INTO log (id) VALUES ($1)", [first]);
      await pause();
      await tx.execute("INSERT INTO log (id) VALUES ($1)", [second]);
    }),
  ready: () => client().query("SELECT 1 AS one"),
  ids: async () => (await client().query("SELECT id FROM log")).rows().map((row) => String(row.id)),
  replace: async (reopen) => {
    const before = client();
    await before.importSnapshot(await before.exportSnapshot());
    if (!reopen) return;
    await before.close();
    db = connect();
    await db.ready();
  },
  close: () => client().close(),
  openLive: () =>
    new Promise((resolve) => {
      const store = client().liveQuery("SELECT COUNT(*) AS c FROM log");
      const settled = () => {
        const snapshot = store.getSnapshot();
        if (snapshot.status === "loading") return;
        resolve(
          snapshot.status === "error" ? `shows ${(snapshot.error as Error).name}` : snapshot.status,
        );
      };
      try {
        store.subscribe(settled);
        settled();
      } catch (error) {
        resolve(`subscribe threw ${(error as Error).name}`);
      }
    }),
});
