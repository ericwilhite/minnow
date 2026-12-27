import { commerceEntities, relationalRowCount, type EntityDefinition } from "../benchmark";
import {
  homeDatasetId,
  homeEngines,
  homeLockName,
  homeQueries,
  homeSizes,
  type HomeResult,
} from "../home-reads";
import { loadDriver, type LoadContext, type PreparedStatement } from "../engines/session";
import librarySizes from "../../components/bench/library-sizes.json";
import { cleanupPartial, newDatasetRecord } from "./datasets";
import { withIndexedDbReads } from "./home-indexeddb";
import { withTursoReads } from "./home-turso";
import {
  measureRead,
  referenceAnswer,
  referenceQueryDefinitions,
  SAMPLE_COUNT,
  type ReferenceQueryDefinition,
} from "./reference-suite";
import { assertNotCancelled, progress, withBenchmarkCleanup } from "./support";

export type HomeLoadContext = LoadContext & { entities: EntityDefinition[] };
export type PrepareRead = (query: ReferenceQueryDefinition) => Promise<PreparedStatement>;

/** One worker owns one temporary copy. Homepage-only read drivers stay out of the full
 * suite's registry, which requires support for custom queries, writes and persistent datasets. */
export async function runHomeReads(requestId: string, payload: unknown): Promise<HomeResult> {
  if (typeof payload !== "object" || !payload) throw new Error("Missing benchmark parameters");
  const input = payload as { engine?: unknown; size?: unknown; capture?: unknown };
  const database = homeEngines.find(({ id }) => id === input.engine);
  if (!database) throw new Error("Unknown homepage benchmark engine");
  const { id: engine } = database;
  const size = homeSizes.find(({ id }) => id === input.size);
  if (!size) throw new Error("Unknown homepage benchmark size");
  const { scale } = size;
  const capture = input.capture === true;
  const all = referenceQueryDefinitions(relationalRowCount("orders", scale));
  const definitions = homeQueries.map(({ id }) => {
    const query = all.find((q) => q.id === id);
    if (!query) throw new Error(`Unknown query ${id}`);
    return query;
  });
  const tables = new Set(definitions.flatMap((query) => query.tables));
  // Keep the full suite's order and item counts. Here six in ten orders have a payment.
  // Use this same five-table profile for the drivers and the independent reference result.
  const entities = commerceEntities
    .filter((entity) => tables.has(entity.name))
    .map((entity) =>
      entity.name === "payments" ? { ...entity, rows: (factor: number) => 600 * factor } : entity,
    );
  const record = newDatasetRecord(
    {
      scale,
      compression: "gzip",
      targetBlockBytes: 1_048_576,
      durability: "relaxed",
      secondaryIndexes: "none",
      engines: [],
    },
    entities,
  );
  if (record.totalRows !== size.rows) throw new Error("Homepage workload size changed");
  const checkCancelled = () => assertNotCancelled(requestId);
  const context: HomeLoadContext = {
    record,
    entities,
    checkCancelled,
    report(message, completed) {
      progress(requestId, { phase: "loading", message, completed, total: record.totalRows });
    },
  };
  async function run(
    prepare: PrepareRead,
    version: string,
    persistence: string,
  ): Promise<HomeResult> {
    const queries: HomeResult["queries"] = [];
    for (const query of definitions) {
      // SQLite executes synchronously. Let the worker receive Stop outside the timed query.
      if (engine === "sqlite") await new Promise<void>((resolve) => setTimeout(resolve, 0));
      checkCancelled();
      progress(requestId, {
        phase: "queries",
        message: query.name,
        completed: queries.length,
        total: definitions.length,
      });
      const measurement = await measureRead(
        () => prepare(query),
        query,
        referenceAnswer(query, scale, entities),
        { single: !capture, checkCancelled },
      );
      checkCancelled();
      queries.push({
        id: query.id,
        sql: engine === "indexeddb" ? null : query.sql,
        ms: measurement.medianMs,
        verified: measurement.supported && measurement.verified,
        ...(measurement.error ? { error: measurement.error } : {}),
      });
    }
    return {
      rows: record.totalRows,
      samples: capture ? SAMPLE_COUNT : 1,
      version,
      persistence,
      queries,
    };
  }

  // Reserve one scratch database per engine. A terminated worker releases its lock, so
  // the next run can remove its copy without racing a benchmark in another tab.
  const locks = (globalThis.navigator as Partial<Navigator> | undefined)?.locks;
  if (!locks) return execute();
  record.id = homeDatasetId;
  // Keep a queued tab's worker watchdog alive while another tab owns this database.
  const waiting = setInterval(() => {
    progress(requestId, {
      phase: "waiting",
      message: "Waiting for another tab",
      completed: 0,
      total: 1,
    });
  }, 5000);
  try {
    return await locks.request(homeLockName(engine), () => {
      clearInterval(waiting);
      return execute();
    });
  } finally {
    clearInterval(waiting);
  }

  async function execute() {
    checkCancelled();
    if (engine === "indexeddb") {
      return withIndexedDbReads(context, (prepare) =>
        run(prepare, "JavaScript", "IndexedDB · one object per row"),
      );
    }
    if (engine === "turso") {
      const bundle = librarySizes.engines.find((entry) => entry.id === engine);
      if (!bundle) throw new Error("Missing Turso version");
      return withTursoReads(context, (prepare) => run(prepare, bundle.version, "OPFS"));
    }
    const driver = await loadDriver(engine);
    if (locks) await cleanupPartial(record, engine);
    checkCancelled();
    return withBenchmarkCleanup(
      async () => {
        const copy = await driver.loadDataset(context);
        record.engines[engine] = copy;
        checkCancelled();
        const session = await driver.openSession(record);
        return withBenchmarkCleanup(
          () => run((query) => session.prepare(query.sql), copy.version, copy.persistence),
          () => session.close(),
        );
      },
      async () => {
        const copy = record.engines[engine];
        if (copy) await driver.deleteDataset(copy);
        else await cleanupPartial(record, engine);
      },
    );
  }
}
