/**
 * Random writes, compactions and imports in which the tab is killed at any physical step (each
 * write, cut and flush of each file), storage fails a flush, another tab takes the store over, or
 * the power goes; then one or more opens, which may be killed or refused as well.
 *
 * Law (storage/contract.ts guarantees 1, 3 and 8; docs, storage):
 * - The database always opens once storage works, and passes `checkIntegrity()`.
 * - An open finds every strict commit that was acknowledged, and nothing that never was written. Of
 *   the one change that got no answer or a failure whose outcome is unknown, it finds all or none.
 * - What an open showed is stored: no later kill, failed open or power loss takes it away. A relaxed
 *   commit may be lost until then.
 *
 * Limits: the simulated IndexedDB cannot take back a commit whose flush failed, so there a storage
 * error refuses the whole transaction instead.
 */
import { afterAll, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { OPEN_SAFETY_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { MinnowDatabase } from "../owner/database.js";
import { fullStorageTiming } from "../owner/full-storage-timing.js";
import { SimulatedCrash } from "../storage/sim-disk.js";
import { FullStorageWorld } from "./full-storage.test-support.js";

vi.setConfig({ testTimeout: 120_000 });
const ROUNDS = 10;
const SEEDS = seedsFor(
  "next-open-safety-generated",
  Array.from({ length: 36 }, (_, index) => 1_000 + index),
);
const reach = createReach("next-open-safety-generated", OPEN_SAFETY_REACH);
const TIMING = { ...fullStorageTiming };

type Rows = ReadonlyMap<number, number>;
const key = (rows: Rows) => JSON.stringify([...rows].sort(([a], [b]) => a - b));
/** The rows of the snapshot that the histories import. */
const IMPORTED: Rows = new Map(Array.from({ length: 30 }, (_, index) => [90_000 + index, index]));
const TABLE = "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)";
let snapshot = new Uint8Array(0);

beforeAll(async () => {
  Object.assign(fullStorageTiming, { probeMs: 5, probeMaxMs: 20, restartMs: 50 });
  const db = await new FullStorageWorld({ store: "OPFS", durability: "strict" }).page();
  await db.execute(TABLE);
  await db.execute("INSERT INTO t SELECT 90000 + g, g, 'p' FROM generate_series(0, 29) s(g)");
  snapshot = Uint8Array.from(await db.exportSnapshot());
  await db.close();
});
afterAll(() => {
  Object.assign(fullStorageTiming, TIMING);
  reach.assertReached();
});
beforeEach(() => {
  vi.spyOn(console, "error").mockImplementation(() => undefined);
});

type Answer<T> = { readonly value: T } | { readonly error: unknown } | "no answer";
async function answer<T>(work: Promise<T>, ms: number): Promise<Answer<T>> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      work.then(
        (value) => ({ value }),
        (error: unknown) => ({ error }),
      ),
      new Promise<"no answer">((resolve) => {
        timer = setTimeout(() => resolve("no answer"), ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

const read = async (db: MinnowDatabase): Promise<Rows> => {
  const result = await db.query<{ id: number; v: number }>("SELECT id, v FROM t");
  return new Map(result.rows().map((row) => [row.id, row.v]));
};

class History {
  readonly #random: () => number;
  readonly #world: FullStorageWorld;
  readonly #store: "OPFS" | "IndexedDB";
  readonly #strict: boolean;
  readonly #trace: string[] = [];
  /** Physical steps until the tab is killed, or -1. */
  #killIn = -1;
  /** Kills the tab at one step of one kind, on the files named, once it met `left` of them. */
  #killAt: { readonly files: RegExp; readonly flush: boolean; left: number } | null = null;
  #killed = false;
  #opening = false;
  #fault: { readonly files: RegExp; left: number; readonly error: () => Error } | null = null;
  #db: MinnowDatabase | null = null;
  #rows: Rows = new Map();
  /** What the next open may find. */
  #allowed: Rows[] = [this.#rows];
  #created = false;
  #version = 0;
  #nextId = 1;

  constructor(seed: number) {
    this.#random = mulberry32(seed);
    this.#store = seed % 3 === 0 ? "IndexedDB" : "OPFS";
    this.#strict = seed % 4 !== 1;
    const durability = this.#strict ? "strict" : "relaxed";
    this.#world = new FullStorageWorld({ store: this.#store, durability, seed });
    reach.reach(this.#store);
    reach.reach(durability);
    this.#tapDisk();
  }

  #int(below: number): number {
    return Math.floor(this.#random() * below);
  }

  #label(text: string): string {
    return `${text} [${this.#trace.join(" | ")}]`;
  }

  /** Read again after each await: the disk's callback sets it. */
  #wasKilled(): boolean {
    return this.#killed;
  }

  get #open(): MinnowDatabase {
    if (this.#db === null) throw new Error("The history has no open database");
    return this.#db;
  }

  #tapDisk(): void {
    const { disk } = this.#world;
    const step = disk.step.bind(disk);
    disk.step = (state, operation) => {
      const file = [...disk.files].find(([, each]) => each === state)?.[0] ?? "?";
      const flush = operation === null;
      const aimed = this.#killAt;
      const hit =
        aimed !== null && aimed.flush === flush && aimed.files.test(file) && aimed.left-- === 0;
      if (this.#killIn === 0 || hit) {
        this.#killIn = -1;
        this.#killAt = null;
        this.#killed = true;
        this.#trace.push(`killed at ${operation?.kind ?? "flush"} ${file}`);
        if (this.#opening) reach.reach("killed during an open");
        else if (file === "idb-wal") reach.reach("killed in a transaction");
        else if (file === "log")
          reach.reach(flush ? "killed before the log's flush" : "killed while writing the log");
        else if (flush && file.startsWith("root-")) reach.reach("killed before a root's flush");
        disk.kill();
        throw new SimulatedCrash();
      }
      const fault = this.#fault;
      const stores = file === "idb-wal" ? operation?.kind === "write" : flush;
      if (fault !== null && stores && fault.left > 0 && fault.files.test(file)) {
        fault.left--;
        this.#trace.push(`failed ${file}`);
        throw fault.error();
      }
      step(state, operation);
      if (this.#killIn > 0) this.#killIn--;
    };
  }

  #failStorage(files: RegExp, times: number): void {
    const quota = this.#random() < 0.5;
    this.#fault = {
      files,
      left: times,
      error: () =>
        new DOMException("The disk failed", quota ? "QuotaExceededError" : "UnknownError"),
    };
  }

  /** Every process of the browser ends, and with `power` what was not flushed may be gone. */
  async #end(power: boolean): Promise<void> {
    const gone = this.#db;
    this.#db = null;
    this.#killIn = -1;
    this.#killAt = null;
    this.#fault = null;
    this.#trace.push(power ? "power loss" : "killed");
    if (power) this.#world.powerLoss();
    else this.#world.kill();
    if (gone !== null) await answer(gone.close(), 30);
  }

  /** Opens the database, also when some tries are killed or refused, and adopts what it shows. */
  async open(): Promise<void> {
    let killedOpens = 0;
    for (let attempt = 0; this.#db === null; attempt++) {
      this.#killed = false;
      const roll = this.#random();
      if (attempt < 2 && roll < 0.35) this.#killIn = this.#int(14);
      else if (attempt < 2 && roll < 0.5)
        this.#failStorage(/root|log|wal/u, this.#random() < 0.7 ? 1 : Infinity);
      const faulty = this.#fault !== null;
      this.#opening = true;
      const opened = await answer(this.#world.page(), 10_000);
      this.#opening = false;
      this.#killIn = -1;
      this.#fault = null;
      if (opened === "no answer") throw new Error(this.#label("an open got no answer"));
      if ("value" in opened) this.#db = opened.value;
      if (this.#wasKilled()) {
        if (++killedOpens === 2) reach.reach("killed during two opens in a row");
        await this.#end(this.#random() < 0.5);
      } else if ("error" in opened) {
        if (!faulty)
          throw new Error(this.#label(`the database does not open: ${String(opened.error)}`), {
            cause: opened.error,
          });
        reach.reach("open refused by a storage error");
        if (this.#random() < 0.5) await this.#end(this.#random() < 0.5);
      }
    }
    const db = this.#open;
    if (!(await db.catalog()).tables.some((table) => table.name === "t")) {
      expect(this.#created && this.#strict, this.#label("the table is lost")).toBe(false);
      expect(this.#allowed.map(key), this.#label("the table is lost")).toContain(key(new Map()));
      await db.execute(TABLE);
      this.#rows = new Map();
    } else {
      const rows = await read(db);
      expect(this.#allowed.map(key), this.#label("rows after an open")).toContain(key(rows));
      this.#rows = rows;
      expect((await db.checkIntegrity()).ok, this.#label("integrity")).toBe(true);
    }
    this.#created = true;
    this.#allowed = [this.#rows];
    this.#trace.push(`shows ${String(this.#rows.size)} rows`);
  }

  #insert(count: number): { readonly sql: string; readonly next: Rows } {
    const next = new Map(this.#rows);
    const first = this.#nextId;
    const v = ++this.#version;
    this.#nextId += count;
    for (let id = first; id < this.#nextId; id++) next.set(id, v);
    const pad = String(this.#int(400));
    return {
      sql: `INSERT INTO t SELECT g, ${String(v)}, repeat('x', ${pad}) FROM generate_series(${String(first)}, ${String(this.#nextId - 1)}) s(g)`,
      next,
    };
  }

  #change(): { readonly sql: string; readonly next: Rows } {
    const roll = this.#random();
    const divisor = 2 + this.#int(5);
    const next = new Map(this.#rows);
    if (this.#rows.size === 0 || roll < 0.7)
      return this.#insert(1 + this.#int(this.#random() < 0.2 ? 200 : 8));
    const where = `WHERE id % ${String(divisor)} = 0`;
    if (roll < 0.87) {
      const v = ++this.#version;
      for (const id of this.#rows.keys()) if (id % divisor === 0) next.set(id, v);
      return { sql: `UPDATE t SET v = ${String(v)} ${where}`, next };
    }
    for (const id of this.#rows.keys()) if (id % divisor === 0) next.delete(id);
    return { sql: `DELETE FROM t ${where}`, next };
  }

  /** One operation; false once the database can take no more of them. */
  async #operate(): Promise<boolean> {
    const db = this.#open;
    const roll = this.#random();
    const kind = roll < 0.65 ? "change" : roll < 0.93 ? "compact" : "import";
    let next = this.#rows;
    let work: Promise<unknown>;
    if (kind === "change") {
      const change = this.#change();
      next = change.next;
      work = db.execute(change.sql);
    } else {
      reach.reach(kind);
      if (kind === "import") next = IMPORTED;
      work = kind === "import" ? db.importSnapshot(snapshot) : db.compact();
    }
    this.#trace.push(kind);
    const done = await answer(
      work,
      this.#killIn >= 0 || this.#killAt !== null || this.#killed ? 1_500 : 10_000,
    );
    if (done !== "no answer" && "value" in done) {
      this.#rows = next;
      if (this.#strict || kind === "import") this.#allowed = [next];
      else this.#allowed.push(next);
      return kind !== "import"; // An import ends the client's database.
    }
    this.#allowed.push(next);
    if (this.#killed) return false;
    expect(done, this.#label("an operation got no answer")).not.toBe("no answer");
    reach.reach("operation failed by a storage error");
    return false;
  }

  /** Another tab takes the locks by force: this one's owner is fenced. */
  async #takeOver(): Promise<void> {
    reach.reach("taken over by another tab");
    this.#trace.push("taken over");
    const { locks } = this.#world;
    for (const name of await locks.query()) (await locks.request(name, { steal: true })).release();
    void this.#open.close().catch(() => undefined);
    this.#db = null;
  }

  async round(): Promise<void> {
    const roll = this.#random();
    if (roll < 0.15) this.#killIn = this.#int(this.#random() < 0.5 ? 6 : 40);
    else if (roll < 0.4)
      // A compaction writes up to three roots; the last one starts a new log.
      this.#killAt = {
        files: this.#random() < 0.6 ? /root|wal/u : /log|data|wal/u,
        flush: this.#random() < 0.6,
        left: this.#int(4),
      };
    else if (roll < 0.55) this.#failStorage(this.#random() < 0.5 ? /root|wal/u : /log|wal/u, 1);
    this.#killed = false;
    let going = true;
    for (let left = 1 + this.#int(4); left > 0 && going; left--)
      going = (await this.#operate()) && !this.#killed;
    this.#killIn = -1;
    this.#killAt = null;
    this.#fault = null;
    const end = this.#random();
    if (this.#wasKilled()) await this.#end(false);
    if (end < 0.3) await this.#end(true);
    else if (this.#db !== null) {
      if (end < 0.6) await this.#end(false);
      else if (end < 0.75) await this.#takeOver();
      else {
        const closed = await answer(this.#open.close(), 10_000);
        expect(closed, this.#label("close() got no answer")).not.toBe("no answer");
        this.#db = null;
      }
    }
    await this.open();
    // What it showed is stored: a power loss, now or after a write that counts on it, keeps it.
    const after = this.#random();
    if (after >= 0.45) return;
    if (after < 0.2) {
      const { sql, next } = this.#insert(1);
      await this.#open.execute(sql);
      this.#rows = next;
      if (this.#strict) this.#allowed = [next];
      else this.#allowed.push(next);
      reach.reach("power loss after a reopen and a write");
    } else reach.reach("power loss right after a reopen showed its rows");
    await this.#end(true);
    await this.open();
  }

  async close(): Promise<void> {
    await answer(this.#open.close(), 10_000);
  }
}

for (const seed of SEEDS)
  it(`keeps what was acknowledged or shown, and always opens (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const history = new History(seed);
    await history.open();
    for (let round = 0; round < ROUNDS; round++) await history.round();
    await history.close();
  });
