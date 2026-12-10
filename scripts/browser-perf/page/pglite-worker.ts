/**
 * PGlite on IndexedDB (`idb://`), in a dedicated worker, so the page can terminate it when a
 * deadline passes. A comparison arm: PostgreSQL itself, so it runs the rebuild's SQL unchanged
 * and must return the PostgreSQL reference's exact result types.
 *
 * Every value except booleans and floats stays PostgreSQL's own text: dates and timestamps must
 * not pass through a JS `Date`, which would reinterpret them in the local zone and drop
 * microseconds.
 */
const PGLITE_ENTRY = "/vendor/pglite/index.js";
const CURSOR_ROWS = 4096;
/** PGlite 0.5.5 schedules a relaxed flush without awaiting it; closing during it throws. */
const RELAXED_CLOSE_SETTLE_MS = 2_000;

interface Field {
  readonly name: string;
  readonly dataTypeID: number;
}
interface Handle {
  exec(sql: string): Promise<unknown>;
  query<T>(
    sql: string,
    params?: unknown[],
    options?: Record<string, unknown>,
  ): Promise<{ rows: T[]; fields: Field[] }>;
  close(): Promise<void>;
}
interface PgliteModule {
  PGlite: { create(dataDir: string, options?: Record<string, unknown>): Promise<Handle> };
}

const text = (value: string): string => value;
// A plain object: PGlite spreads `parsers`, so only own enumerable keys take effect.
const PARSERS: Record<number, (value: string) => unknown> = {
  16: (value) => value === "t",
  700: Number,
  701: Number,
  20: text,
  1082: text,
  1114: text,
  1184: text,
  1700: text,
};

let pg: Handle | undefined;
let relaxed = false;
let pending: { rows: unknown[][]; fields: Field[] } | undefined;
let offset = 0;

function handle(): Handle {
  if (pg === undefined) throw new Error("PGlite is not open");
  return pg;
}

const arrayQuery = (sql: string) =>
  handle().query<unknown[]>(sql, [], { rowMode: "array", parsers: PARSERS });

type WorkerRequest = { readonly id: number; readonly op: string } & Record<string, unknown>;

const operations: Record<string, (request: WorkerRequest) => Promise<unknown>> = {
  async open(request) {
    const db = request.db as string;
    if (request.fresh === true) {
      await new Promise<void>((resolve, reject) => {
        const deleting = indexedDB.deleteDatabase(`/pglite/${db}`);
        deleting.onsuccess = () => resolve();
        deleting.onerror = () => reject(new Error("could not delete the PGlite database"));
        deleting.onblocked = () => reject(new Error("PGlite database deletion blocked"));
      });
    }
    const module = (await import(/* @vite-ignore */ PGLITE_ENTRY)) as PgliteModule;
    // Loads keep PGlite's default durability (relaxed writes fail in 0.5.5); reads, which write
    // nothing, open relaxed as the site benchmark does.
    relaxed = request.fresh !== true;
    pg = await module.PGlite.create(`idb://${db}`, relaxed ? { relaxedDurability: true } : {});
    await pg.exec("SET TimeZone = 'UTC'; SET DateStyle = 'ISO, YMD'; SET extra_float_digits = 3");
    const version = await pg.query<{ v: string }>("SELECT version() AS v");
    return { version: version.rows[0]?.v, store: "idb://", relaxedDurability: relaxed };
  },
  async exec(request) {
    await handle().exec(request.sql as string);
    return true;
  },
  async query(request) {
    const result = await arrayQuery(request.sql as string);
    return { fields: result.fields, rows: result.rows };
  },
  /** PostgreSQL's result types as `format_type` spells them, with their typmods. */
  async describe(request) {
    const pg = handle();
    await pg.exec(`BEGIN; CREATE TEMP VIEW perf_answer AS ${request.sql as string}`);
    try {
      const fields = await pg.query<{ type: string }>(
        `SELECT format_type(atttypid, atttypmod) AS type FROM pg_attribute
         WHERE attrelid = 'pg_temp.perf_answer'::regclass AND attnum > 0 ORDER BY attnum`,
      );
      return fields.rows.map((row) => row.type);
    } finally {
      await pg.exec("ROLLBACK");
    }
  },
  /** One COPY of CSV text, as the PostgreSQL reference loads. */
  async copy(request) {
    await handle().query(`COPY ${request.table as string} FROM '/dev/blob' WITH (FORMAT csv)`, [], {
      blob: new Blob([request.csv as string]),
    });
    return true;
  },
  /**
   * Runs the export as one query and hands its rows back in bounded batches. A server-side
   * cursor would deliver incrementally, but PGlite 0.5.5 starts an unawaited IDBFS flush after
   * each relaxed statement, and a run of FETCHes races it ("ErrnoError"). So PGlite's export
   * time includes materializing the whole result in the worker.
   */
  async cursor(request) {
    pending = await arrayQuery(request.sql as string);
    offset = 0;
    return true;
  },
  async next() {
    const result = pending;
    if (result === undefined) throw new Error("no open PGlite export");
    const rows = result.rows.slice(offset, offset + CURSOR_ROWS);
    offset += rows.length;
    const done = offset >= result.rows.length;
    if (done) pending = undefined;
    return { fields: result.fields, rows, done };
  },
  async close() {
    if (pg === undefined) return true;
    pending = undefined;
    if (relaxed) await new Promise((resolve) => setTimeout(resolve, RELAXED_CLOSE_SETTLE_MS));
    const closing = pg;
    pg = undefined;
    await closing.close();
    return true;
  },
};

addEventListener("message", (event: MessageEvent<WorkerRequest>) => {
  const request = event.data;
  void (async () => {
    try {
      const operation = operations[request.op];
      if (operation === undefined) throw new Error(`Unknown PGlite operation ${request.op}`);
      postMessage({ id: request.id, result: await operation(request) });
    } catch (error) {
      const failure = error instanceof Error ? error : new Error(String(error));
      postMessage({ id: request.id, error: { name: failure.name, message: failure.message } });
    }
  })();
});

export {};
