import { column, schema, table } from "@minnowdb/core";
import { connectWorkerClient, type MinnowDatabaseClient } from "@minnowdb/core/client";
import { readSnapshotSummary } from "@minnowdb/core/snapshots";
import {
  ensureOriginPersistence,
  OriginPersistenceRequiredError,
} from "@minnowdb/core/storage/persistence";
import { mountMinnowDevtools } from "@minnowdb/devtools";
import { streamCsv, streamNdjson } from "@minnowdb/export";
import { createKysely } from "@minnowdb/kysely";
import { useLiveQuery } from "@minnowdb/react";
import { createElement } from "react";
import { createRoot } from "react-dom/client";

const items = table("items", {
  id: column.integer().unique(),
  name: column.string(),
  score: column.number(),
});
const appSchema = schema([items]);
void ensureOriginPersistence;
void OriginPersistenceRequiredError;

interface SmokeResult {
  migrationTables: string[];
  workerRows: Array<{ id: number; name: string; score: number }>;
  kyselyScore: number;
  liveRows: number;
  csv: string;
  ndjsonLines: number;
  snapshotTables: number;
  restoredRows: number;
  reopenedRows: number;
  reactText: string;
  devtoolsMounted: boolean;
}

declare global {
  interface Window {
    runConsumerSmoke(): Promise<SmokeResult>;
  }
}

function createClient(name: string): MinnowDatabaseClient {
  return connectWorkerClient({
    database: name,
    locks: navigator.locks,
    openBroker: null,
    createOwnerWorker: () =>
      new Worker(new URL("./db-worker.ts", import.meta.url), { type: "module" }),
    context: () => ({
      kind: "page",
      visible: true,
      platform: { mobile: false },
      superseded: false,
    }),
    platform: { mobile: false },
    announcements: false,
  });
}

async function waitFor<T>(read: () => T | undefined, label: string): Promise<T> {
  const deadline = performance.now() + 10_000;
  for (;;) {
    const value = read();
    if (value !== undefined) return value;
    if (performance.now() >= deadline) throw new Error(`Timed out waiting for ${label}`);
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

async function deleteIndexedDb(name: string): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    const request = indexedDB.deleteDatabase(name);
    request.addEventListener("success", () => resolve());
    request.addEventListener("error", () => reject(request.error ?? new Error("delete failed")));
    request.addEventListener("blocked", () =>
      reject(new Error(`IndexedDB deletion blocked: ${name}`)),
    );
  });
}

async function deleteOpfsDir(name: string): Promise<void> {
  try {
    const root = await navigator.storage.getDirectory();
    await root.removeEntry(name, { recursive: true });
  } catch {
    // Ignore if absent.
  }
}

async function streamText(stream: ReadableStream<Uint8Array>): Promise<string> {
  return new Response(stream).text();
}

async function collectBytes(stream: AsyncIterable<Uint8Array>): Promise<Uint8Array> {
  const chunks: Uint8Array[] = [];
  let total = 0;
  for await (const chunk of stream) {
    chunks.push(chunk);
    total += chunk.byteLength;
  }
  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}

async function verifyWorkerApiParity(client: MinnowDatabaseClient): Promise<void> {
  await client.execute(
    "CREATE TABLE worker_api_parity (id INTEGER PRIMARY KEY, body TEXT NOT NULL, obsolete TEXT)",
  );
  await client.insert("worker_api_parity", [{ id: 1, body: "worker API parity", obsolete: null }]);
  await client.execute(
    "CREATE VIEW worker_api_parity_view AS SELECT id, body FROM worker_api_parity",
  );
  await client.execute("CREATE INDEX worker_api_parity_body ON worker_api_parity (body)");
  await client.execute("DROP INDEX worker_api_parity_body");
  await client.execute("DROP VIEW worker_api_parity_view");
  await client.execute("ALTER TABLE worker_api_parity DROP COLUMN obsolete");

  const deleted = await client.delete("worker_api_parity", [{ id: 1 }]);
  const remaining = await client.query("SELECT id FROM worker_api_parity");
  if (deleted.affectedRows !== 1 || remaining.rowCount !== 0) {
    throw new Error("The worker delete API did not remove its row");
  }
  await client.execute("DROP TABLE worker_api_parity");
}

async function reactProbe(rowCount: number): Promise<string> {
  const node = document.createElement("div");
  document.body.append(node);
  const snapshot = { status: "ready" as const, rows: Array.from({ length: rowCount }) };
  const store = {
    subscribe: () => () => undefined,
    getSnapshot: () => snapshot,
    getServerSnapshot: () => snapshot,
  };
  function Probe() {
    const current = useLiveQuery(store);
    return createElement("span", null, `${String(current.rows.length)} rows`);
  }
  const root = createRoot(node);
  try {
    root.render(createElement(Probe));
    return await waitFor(
      () => (node.textContent === `${String(rowCount)} rows` ? node.textContent : undefined),
      "the React adapter",
    );
  } finally {
    root.unmount();
    node.remove();
  }
}

async function runConsumerSmoke(): Promise<SmokeResult> {
  const identity = crypto.randomUUID();
  const indexedDbName = `minnow-consumer-idb-${identity}`;
  const opfsName = `minnow-consumer-opfs-${identity}`;
  let indexedDbClient: MinnowDatabaseClient | undefined;
  let restoredClient: MinnowDatabaseClient | undefined;
  let reopenedClient: MinnowDatabaseClient | undefined;

  try {
    indexedDbClient = createClient(indexedDbName);
    await indexedDbClient.ready();
    await verifyWorkerApiParity(indexedDbClient);
    const migration = await indexedDbClient.migrate(appSchema);
    await indexedDbClient.execute(
      "INSERT INTO items (id, name, score) VALUES ($1, $2, $3), ($4, $5, $6)",
      [1, "Ada", 10, 2, "Grace", 20],
    );

    const first = await indexedDbClient.query("SELECT id, name, score FROM items ORDER BY id");
    const kysely = createKysely({ driver: indexedDbClient, schema: appSchema });
    const kyselyRows = await kysely
      .selectFrom("items")
      .select(["id", "name", "score"])
      .orderBy("id")
      .execute();
    await kysely.destroy();

    const live = indexedDbClient.liveQuery<{ id: number; name: string; score: number }>(
      "SELECT id, name, score FROM items ORDER BY id",
    );
    const unsubscribe = live.subscribe(() => undefined);
    await waitFor(() => {
      const snap = live.getSnapshot();
      return snap.status === "ready" && snap.rows.length === 2 ? snap : undefined;
    }, "initial live rows");
    await indexedDbClient.execute("INSERT INTO items (id, name, score) VALUES ($1, $2, $3)", [
      3,
      "Linus",
      30,
    ]);
    const liveResult = await waitFor(() => {
      const snap = live.getSnapshot();
      if (snap.status === "error") throw snap.error;
      return snap.status === "ready" && snap.rows.length === 3 ? snap : undefined;
    }, "updated live rows");
    unsubscribe();
    await live.close();

    const csv = await streamText(
      streamCsv(indexedDbClient, "SELECT id, name, score FROM items ORDER BY id"),
    );
    const ndjson = await streamText(
      streamNdjson(indexedDbClient, "SELECT id, name, score FROM items ORDER BY id"),
    );

    const mounted = mountMinnowDevtools(indexedDbClient, { mode: "inline" });
    const devtoolsMounted = mounted.element.shadowRoot !== null;
    mounted.destroy();
    const reactText = await reactProbe(liveResult.rows.length);

    const snapshot = await collectBytes(indexedDbClient.exportSnapshotStream());
    const summary = readSnapshotSummary(snapshot);
    await indexedDbClient.close();
    indexedDbClient = undefined;

    restoredClient = createClient(opfsName);
    await restoredClient.ready();
    await restoredClient.importSnapshot(snapshot);
    await restoredClient.close();
    restoredClient = undefined;

    restoredClient = createClient(opfsName);
    await restoredClient.ready();
    const restored = await restoredClient.query("SELECT id FROM items ORDER BY id");
    await restoredClient.close();
    restoredClient = undefined;

    reopenedClient = createClient(opfsName);
    await reopenedClient.ready();
    const reopened = await reopenedClient.query("SELECT id FROM items ORDER BY id");
    await reopenedClient.close();
    reopenedClient = undefined;

    return {
      migrationTables: migration.steps.flatMap((step) =>
        step.kind === "create-table" ? [step.table.name] : [],
      ),
      workerRows: first.rows() as Array<{ id: number; name: string; score: number }>,
      kyselyScore: kyselyRows.reduce((total, row) => total + row.score, 0),
      liveRows: liveResult.rows.length,
      csv,
      ndjsonLines: ndjson.trim().split("\n").length,
      snapshotTables: summary.tableCount,
      restoredRows: restored.rowCount,
      reopenedRows: reopened.rowCount,
      reactText,
      devtoolsMounted,
    };
  } finally {
    await reopenedClient?.close().catch(() => undefined);
    await restoredClient?.close().catch(() => undefined);
    await indexedDbClient?.close().catch(() => undefined);
    await deleteOpfsDir(opfsName);
    await deleteIndexedDb(indexedDbName);
  }
}

window.runConsumerSmoke = runConsumerSmoke;
const status = document.querySelector("#status");
if (status !== null) status.textContent = "ready";
