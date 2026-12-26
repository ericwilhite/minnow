/**
 * The production owner, its fixtures and its time bounds, shared by the suites that hold memory
 * beside a cursor waiting for its caller: cursor-caller-wait-memory.test.ts (the law and the
 * defects) and the projection-memory-*.test.ts files. They are separate files so that coverage
 * runs, several times slower on their large `repeat()` values, spread over CI's parts.
 */
import { afterEach, beforeEach, vi } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { openOwner } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";

export const COVERAGE = process.env.MINNOW_COVERAGE_RUN === "1";
export const MiB = 1 << 20;
/** One statement settles within this bound without waiting for the 30 s sweep. */
export const QUICK_MS = COVERAGE ? 15_000 : 5_000;
/** Hang guard for one statement: it fails a stall without waiting for the test timeout. */
export const STATEMENT_MS = COVERAGE ? 300_000 : 40_000;
/** Hang guard for a whole cursor loop. Generous: a loaded machine runs it several times slower. */
export const LOOP_MS = COVERAGE ? 900_000 : 200_000;

export const t = table(
  "t",
  { id: column.integer(), n: column.integer().nullable(), body: column.text().nullable() },
  { primaryKey: ["id"] },
);
export const u = table(
  "u",
  { id: column.integer(), v: column.integer(), note: column.text().nullable() },
  { primaryKey: ["id"] },
);

/** Per file: the test timeout, and the governor's stall detector restored after each test. */
export function useMemoryWaitHarness(): void {
  vi.setConfig({ testTimeout: COVERAGE ? 1_800_000 : 300_000 });
  let previousStall: number | null = null;
  beforeEach(() => {
    previousStall = Governor.stallAfterMs;
  });
  afterEach(() => {
    Governor.stallAfterMs = previousStall;
  });
}

export type Db = MinnowDatabaseClient;

/** The production owner over a memory backend, and clients over real ports (tabs). */
export async function productionOwner(memoryLimitBytes?: number) {
  const owner = await openOwner({
    backend: new MemoryBackend(),
    ...(memoryLimitBytes === undefined ? {} : { memoryLimitBytes }),
  });
  const closers: Array<() => void> = [];
  const connect = async () => {
    const channel = new MessageChannel();
    owner.accept(channel.port2);
    const protocol = new ProtocolClient();
    await protocol.connect(channel.port1);
    closers.push(() => {
      protocol.close();
      channel.port1.close();
      channel.port2.close();
    });
    return {
      db: new MinnowDatabaseClient(protocol, { ready: Promise.resolve() }),
      port: channel.port1,
    };
  };
  const first = await connect();
  const governor = owner.governor;
  if (!(governor instanceof Governor)) throw new Error("expected the owner's Governor");
  return {
    owner,
    governor,
    db: first.db,
    port: first.port,
    connect,
    async close() {
      for (const close of closers) close();
      await owner.close();
    },
  };
}

/**
 * Parks every byte an admission can take, as cursors waiting for their caller would, down to steps
 * of `least`: how much real cursors hold changes with the engine's sizing. Each step also asks for
 * idle credit and caches that others give back. Returns the release.
 */
export async function parkRest(governor: Governor, least = 64 << 10): Promise<() => void> {
  const releases: Array<() => void> = [];
  for (let bytes = 128 * MiB; bytes >= least;) {
    try {
      const grant = await governor.admit({
        label: "parked result",
        minimumBytes: bytes,
        spillable: false,
        signal: AbortSignal.timeout(100),
      });
      const resume = governor.waitForCaller(() => ({ grants: [grant] }));
      releases.push(() => {
        resume();
        grant.close();
      });
    } catch (error) {
      // Refused, or it waits for something else to finish: ask for less.
      if (!(error instanceof MemoryAdmissionError || error instanceof DOMException)) throw error;
      bytes >>= 1;
    }
  }
  return () => {
    for (const release of releases) release();
  };
}

/** `rows` rows of 5 MiB in `t`. */
export async function fillWide(db: Db, rows: number) {
  await db.migrate(schema([t]));
  for (let id = 1; id <= rows; id++)
    await db.insert("t", [{ id, n: 0, body: String(id % 10).repeat(5 * MiB) }]);
}

/** 50,000 rows of about 230 bytes in `u`: about 11 MB, far over a cursor's 2 MiB window. */
export const NARROW_ROWS = 50_000;
export async function fillNarrow(db: Db) {
  await db.migrate(schema([u]));
  await db.execute(
    `INSERT INTO u SELECT g, 0, repeat('n', 220) || g FROM generate_series(1, ${String(NARROW_ROWS)}) g`,
  );
}

/** Settles `work` and how long it took, or says it did not settle within `ms`. */
export async function timed(
  label: string,
  work: Promise<unknown>,
  ms = STATEMENT_MS,
): Promise<{ readonly error: unknown; readonly ms: number }> {
  const started = performance.now();
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const error = await Promise.race([
      work.then(
        () => null,
        (error: unknown) => error,
      ),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          reject(new Error(`${label} did not settle within ${String(ms)} ms`));
        }, ms);
      }),
    ]);
    return { error, ms: performance.now() - started };
  } finally {
    clearTimeout(timer);
  }
}

export const sumN = async (db: Db) =>
  Number(((await db.query("SELECT sum(n) AS s FROM t")).rows()[0] as { s: unknown }).s);

export const TRANSIENT = {
  name: "MemoryAdmissionError",
  code: "MINNOW_MEMORY_ADMISSION",
  sqlState: "53200",
  overCap: false,
} as const;
export const DETERMINISTIC = { ...TRANSIENT, overCap: true } as const;
