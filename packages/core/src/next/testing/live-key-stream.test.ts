/**
 * The owner's stream of key changes beside live results, at the message port.
 *
 * Law: owner/protocol.ts `KeyChangesOpenRequest`, `KeyChangesUpdate` and `Live.keysThrough`. Every
 * recorded key change arrives once and in order, for a statement of any size and across reconnects,
 * and no live result shows one before it was sent. A page that takes no more is sent no more. With a
 * retention of 0 nothing is told, and `Live.rekeys` says which rows changed their key.
 */
import { afterAll, describe, expect, it } from "vitest";
import { createReach, LIVE_KEY_STREAM_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { REKEY_BYTES } from "../access/changes.js";
import { STREAM_PART_BYTES, STREAM_WINDOW_BYTES, KeyStream } from "../live/key-stream.js";
import { LIVE_UNACKED_DROP_MS } from "../live/constants.js";
import type { KeyChange } from "../owner/api.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { readKeyChanges } from "../owner/live-keys.js";
import { PROTOCOL_VERSION, type Live, type OwnerMessage } from "../owner/protocol.js";
import type { OwnerServer } from "../owner/server.js";
import {
  changedKeys,
  publicationTurn,
  setup,
  until,
  WITHOUT_FORWARDS,
} from "./live-runtime.test-support.js";

const reach = createReach("next-live-key-stream", LIVE_KEY_STREAM_REACH);
afterAll(() => {
  reach.assertReached();
});

const CAP = 256 * 1024 * 1024;
const KEYS = 1;
let clients = 0;

/** A page that keeps what it is sent, checks its order, and acknowledges while `takes` is set. */
class Page {
  readonly changes: KeyChange[] = [];
  readonly results: Live[] = [];
  opened: number | null = null;
  through = 0;
  parts = 0;
  gaps = 0;
  ended: OwnerMessage | null = null;
  takes = true;
  #seq = 0;
  #untaken: Array<() => void> = [];
  readonly #port;

  constructor(server: OwnerServer) {
    this.#port = {
      onmessage: null as ((event: MessageEvent) => void) | null,
      postMessage: (message: unknown) => {
        this.#take(structuredClone(message) as OwnerMessage);
      },
    };
    server.accept(this.#port);
    this.#send({
      t: "hello",
      databaseId: null,
      protocol: PROTOCOL_VERSION,
      build: "test",
      clientId: (++clients).toString(16).padStart(32, "0"),
      livenessLock: "",
      previousOwnerId: null,
      generation: 1,
    });
  }

  open(after?: number): this {
    this.through = after ?? 0;
    this.#request({ t: "keyChangesOpen", ...(after === undefined ? {} : { after }) });
    expect(this.#seq).toBe(KEYS);
    return this;
  }
  subscribe(text: string): number {
    this.#request({ t: "subscribe", text, params: [] });
    return this.#seq;
  }
  take(): void {
    this.takes = true;
    for (const acknowledge of this.#untaken.splice(0)) acknowledge();
  }
  close(): void {
    this.#send({ t: "bye" });
  }

  #request(body: object): void {
    const seq = ++this.#seq;
    this.#send({
      seq,
      sentAtMs: Date.now(),
      resolvedThrough: seq - 1,
      live: false,
      resendable: true,
      retry: false,
      generation: 1,
      ...body,
    });
  }
  #send(message: object): void {
    this.#port.onmessage?.({ data: message } as MessageEvent);
  }
  #acknowledge(target: number, version: number): void {
    const acknowledge = () => {
      this.#send({ t: "liveAck", target, version });
    };
    if (this.takes) queueMicrotask(acknowledge);
    else this.#untaken.push(acknowledge);
  }
  #take(message: OwnerMessage): void {
    if (message.t === "keyChangesOpened") this.opened = this.through = message.through;
    else if (message.t === "keyChanges") {
      expect(message.seq).toBe(KEYS);
      expect(message.through).toBeGreaterThan(this.through);
      for (const { ordinals } of message.runs)
        for (const ordinal of ordinals ?? []) {
          expect(ordinal > this.through && ordinal <= message.through).toBe(true);
          this.through = ordinal;
        }
      this.through = message.through;
      this.parts++;
      if (message.gap) this.gaps++;
      for (const run of message.runs) this.changes.push(...readKeyChanges(run));
      this.#acknowledge(message.seq, message.through);
    } else if (
      message.t === "live" ||
      (message.t === "done" && message.liveVersion !== undefined)
    ) {
      const { keysThrough = 0 } = message;
      const size = message.t === "live" ? message.size : message.liveSize;
      if (size === undefined) throw new Error("A result comes without its size");
      if (this.opened !== null)
        expect(this.through, "a result shows a change not sent").toBeGreaterThanOrEqual(
          keysThrough,
        );
      const version = message.t === "live" ? message.version : (message.liveVersion ?? 0);
      this.results.push({
        rekeys: [],
        reset: true,
        ...message,
        size,
        t: "live",
        version,
      });
      this.#acknowledge(message.seq, version);
    } else if (message.t === "liveEnded" || message.t === "error") this.ended = message;
  }
}

type Active = Awaited<ReturnType<typeof setup>>;
async function withOwner(
  run: (active: Active, sql: (...statements: string[]) => Promise<void>) => Promise<void>,
  keyForwarding: Parameters<typeof setup>[2] = { now: () => Date.now(), retentionMs: 864_000_000 },
): Promise<void> {
  const active = await setup(CAP, undefined, keyForwarding);
  try {
    await run(active, async (...statements) => {
      for (const statement of statements) await active.client.query(statement);
    });
    await until(() => active.engine.live === undefined || active.engine.live.stats.running === 0);
  } finally {
    await active.close();
  }
  expect(active.h.governor.usedBytes).toBe(0);
}
const rowsOf = ({ frames }: Live) => frames.reduce((sum, frame) => sum + frame.rowCount, 0);

describe("the stream of key changes", () => {
  for (const rows of [1, 9, 50, 5_000, 50_000])
    for (const children of [0, 9, 10_000])
      it(`tells every changed key of ${String(rows)} rows with ${String(children)} children`, async () => {
        await withOwner(async ({ server, h }, sql) => {
          await sql(
            "CREATE TABLE p (id INTEGER PRIMARY KEY)",
            "CREATE TABLE c (n INTEGER PRIMARY KEY, p INTEGER REFERENCES p (id))",
            `INSERT INTO p SELECT -i FROM generate_series(1, ${String(rows)}) AS s (i)`,
            `INSERT INTO c SELECT i, -1 - i % ${String(rows)} FROM generate_series(1, ${String(children)}) AS s (i)`,
          );
          const page = new Page(server).open();
          page.subscribe("SELECT count(*) FROM p WHERE id > 0");
          page.subscribe("SELECT n, p FROM c ORDER BY n LIMIT 5");
          await until(() => page.results.length === 2);
          await sql("UPDATE p SET id = 1000000 - id");
          await until(() => page.results.length === (children === 0 ? 3 : 4));
          expect(page.changes).toHaveLength(rows);
          expect(new Set(page.changes.map(({ from }) => from)).size).toBe(rows);
          for (const { from, table, to } of page.changes)
            expect(table === "p" && to === 1_000_000 - Number(from)).toBe(true);
          const pageThrough = page.through;
          expect(page.results.slice(2).map(({ keysThrough }) => keysThrough)).toEqual(
            page.results.slice(2).map(() => pageThrough),
          );
          if (rows === 50_000) expect(page.parts).toBeGreaterThan(1);
          expect(h.governor.peakBytes).toBeLessThan(CAP);
          page.close();
        });
      }, 120_000);

  it("sends no more than its window to a page that takes nothing, and holds back its results", async () => {
    await withOwner(async ({ engine, server }, sql) => {
      await sql(
        "CREATE TABLE p (id TEXT PRIMARY KEY)",
        "CREATE TABLE other (id INTEGER PRIMARY KEY)",
        "INSERT INTO p SELECT repeat('k', 500) || i FROM generate_series(1, 5000) AS s (i)",
      );
      const page = new Page(server).open();
      const other = new Page(server);
      const query = "SELECT count(*) FROM p WHERE id LIKE 'n%'";
      page.subscribe(query);
      other.subscribe(query);
      await until(() => page.results.length === 1 && other.results.length === 1);
      const before = engine.live?.retainedBytes ?? 0;
      page.takes = false;
      await sql("UPDATE p SET id = 'n' || id");
      await until(() => other.results.length === 2);
      await publicationTurn();
      expect(page.results).toHaveLength(1);
      expect(page.changes.length).toBeGreaterThan(0);
      expect(page.changes.length).toBeLessThan(5_000);
      const held = (engine.live?.retainedBytes ?? 0) - before;
      expect(held).toBeLessThan(STREAM_WINDOW_BYTES + 2 * STREAM_PART_BYTES);
      await sql("INSERT INTO p VALUES ('new')");
      await until(() => other.results.length === 3);
      expect(page.results).toHaveLength(1);
      page.take();
      await until(() => page.results.length === 2);
      expect(page.changes).toHaveLength(5_000);
      await until(() => (engine.live?.retainedBytes ?? 0) < before + 64 * 1024);
      page.close();
      other.close();
    });
  });

  it("goes on after the ordinal a page asks for, and says where when changes are gone", async () => {
    let now = 1_000;
    await withOwner(
      async ({ server }, sql) => {
        await sql("CREATE TABLE p (id INTEGER PRIMARY KEY)", "INSERT INTO p VALUES (1)");
        const first = new Page(server).open();
        await until(() => first.opened !== null);
        expect(first.opened).toBe(0);
        await sql("UPDATE p SET id = 2", "UPDATE p SET id = 3");
        await until(() => first.changes.length === 2);
        const seen = first.through;
        first.close();
        await sql("UPDATE p SET id = 4", "UPDATE p SET id = 5");
        const second = new Page(server).open(seen);
        await until(() => second.changes.length === 2);
        expect(second.opened).toBe(seen);
        expect(second.changes).toEqual([
          { table: "p", from: 3, to: 4 },
          { table: "p", from: 4, to: 5 },
        ]);
        const last = second.through;
        // A page of a store whose last commits were lost asks for more than there is.
        const ahead = new Page(server).open(last + 100);
        await until(() => ahead.opened !== null);
        expect(ahead.opened).toBe(last);
        now += 5_000;
        // Clears the expired ones.
        await sql("UPDATE p SET id = 6");
        const third = new Page(server).open(seen);
        await until(() => third.opened !== null);
        expect(third.opened).toBe(last);
        await sql("UPDATE p SET id = 7");
        for (const page of [second, ahead, third]) {
          await until(() => page.changes.at(-1)?.to === 7);
          expect(page.gaps).toBe(0);
          page.close();
        }
        expect(third.changes).toEqual([
          { table: "p", from: 5, to: 6 },
          { table: "p", from: 6, to: 7 },
        ]);
      },
      { now: () => now, retentionMs: 1_000 },
    );
  });

  it("gives keys of every type as a query returns them", async () => {
    const rows = 600;
    const kinds: ReadonlyArray<readonly [string, (n: string) => string]> = [
      ["INTEGER", (n) => n],
      ["BIGINT", (n) => `9007199254740993 * (${n} % 2) + ${n}`],
      ["TEXT", (n) => `repeat('é', ${n} % 7) || ${n}`],
      [
        "UUID",
        (n) => `CAST('00000000-0000-4000-8000-' || lpad(CAST(${n} AS TEXT), 12, '0') AS UUID)`,
      ],
      ["DATE", (n) => `DATE '2020-01-01' + ${n}`],
      ["TIMESTAMP", (n) => `TIMESTAMP '1969-12-01 00:00:00.123456' + ${n} * INTERVAL '1 hour'`],
      ["NUMERIC", (n) => `${n} / 8.0`],
      ["NUMERIC(38, 4)", (n) => `10000000000000000000000000000000.5 * (${n} % 2) + ${n}`],
      ["DOUBLE PRECISION", (n) => `CAST(${n} AS DOUBLE PRECISION) / 7`],
      ["BOOLEAN", (n) => `${n} % 2 = 0`],
    ];
    await withOwner(async ({ server, client }, sql) => {
      const columns = kinds.map((_, c) => `k${String(c)}`);
      const names = columns.join(", ");
      const values = (n: string) => kinds.map(([, value]) => value(n)).join(", ");
      await sql(
        `CREATE TABLE t (n INTEGER, ${kinds.map(([type], c) => `k${String(c)} ${type}`).join(", ")}, PRIMARY KEY (${names}))`,
        `INSERT INTO t SELECT i, ${values("i")} FROM generate_series(1, ${String(rows)}) AS s (i)`,
      );
      const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
      const keys = async () => (await db.query(`SELECT ${names} FROM t ORDER BY n`)).tuples();
      const page = new Page(server).open();
      await until(() => page.opened !== null);
      const before = await keys();
      await sql(
        `UPDATE t SET ${columns.map((name, c) => `${name} = ${kinds[c]?.[1]("(n + 1000)") ?? ""}`).join(", ")}`,
      );
      await until(() => page.changes.length === rows);
      const after = await keys();
      const told = new Map(page.changes.map(({ from, to }) => [String(from), { from, to }]));
      for (const [k, from] of before.entries())
        expect(told.get(String(from))).toEqual({ from, to: after[k] });
      page.close();
    });
  });

  it("tells a later page of keys that a parent gave back since", async () => {
    await withOwner(async ({ server }, sql) => {
      await sql(
        "CREATE TABLE p (r INTEGER PRIMARY KEY)",
        "CREATE TABLE c (r INTEGER REFERENCES p (r) ON UPDATE CASCADE, line INTEGER, PRIMARY KEY (r, line))",
        "INSERT INTO p VALUES (1), (2)",
        "INSERT INTO c VALUES (1, 1)",
      );
      const page = new Page(server).open();
      for (let k = 0; k < 3; k++) await sql("UPDATE p SET r = 3 - r");
      const told = [
        { table: "c", from: [1, 1], to: [2, 1] },
        { table: "c", from: [2, 1], to: [1, 1] },
        { table: "c", from: [1, 1], to: [2, 1] },
      ];
      await until(() => page.changes.length === told.length);
      const later = new Page(server).open(0);
      await until(() => later.changes.length === told.length);
      expect([page.changes, later.changes]).toEqual([told, told]);
      expect([page.gaps, later.gaps]).toEqual([0, 0]);
      page.close();
      later.close();
    });
  });

  it("ends when its page closes it or opens it again", async () => {
    await withOwner(async ({ engine, server }, sql) => {
      await sql("CREATE TABLE p (id INTEGER PRIMARY KEY)", "INSERT INTO p VALUES (1)");
      const page = new Page(server).open();
      await until(() => page.opened !== null);
      const held = engine.live?.retainedBytes ?? 0;
      page.close();
      expect(engine.live?.retainedBytes ?? 0).toBeLessThan(held);
      await sql("UPDATE p SET id = 2");
      await publicationTurn();
      expect(page.changes).toEqual([]);
    });
  });

  for (const seed of seedsFor("next-live-key-stream", [9301, 9302, 9303, 9304]))
    it(`tells every change once and in order, seed=${String(seed)}`, async () => {
      reach.beginHistory();
      const random = mulberry32(seed);
      const below = (n: number) => Math.floor(random() * n);
      await withOwner(async (active, sql) => {
        const { client, engine } = active;
        await sql(
          "CREATE TABLE p (id INTEGER PRIMARY KEY, v INTEGER)",
          "CREATE TABLE c (n INTEGER, p INTEGER REFERENCES p (id), PRIMARY KEY (n, p))",
          "INSERT INTO p SELECT i, i FROM generate_series(1, 300) AS s (i)",
          "INSERT INTO c SELECT i, i % 300 + 1 FROM generate_series(1, 200) AS s (i)",
        );
        const queries = [
          "SELECT id, v FROM p WHERE v <= 20 ORDER BY v",
          "SELECT n, p FROM c ORDER BY n LIMIT 30",
          "SELECT id FROM p WHERE id = 7",
        ];
        const delivered: KeyChange[] = [];
        let page = new Page(active.server).open();
        for (const query of queries) page.subscribe(query);
        await until(() => page.results.length === queries.length);
        let next = 1_000;
        for (let step = 0; step < 30; step++) {
          const transaction = random() < 0.3;
          const undone = transaction && random() < 0.5;
          if (transaction) await sql("BEGIN");
          for (let k = transaction ? 1 + below(3) : 1; k > 0; k--) {
            const from = 1 + below(300);
            const count = [1, 1, 5, 120][below(4)] ?? 1;
            next += 1_000;
            await sql(
              random() < 0.8
                ? `UPDATE p SET id = ${String(next)} + v WHERE v BETWEEN ${String(from)} AND ${String(from + count - 1)}`
                : `UPDATE p SET v = -v WHERE v = ${String(from)}`,
            );
            if (count > 100) reach.reach("a large rekey");
          }
          if (transaction) await sql(undone ? "ROLLBACK" : "COMMIT");
          if (undone) reach.reach("a rekey rolled back");
          const act = below(6);
          if (act === 0) {
            page.takes = false;
            reach.reach("a page that waits");
          } else if (act === 1) page.take();
          else if (act === 2) {
            // The page goes away, with what it took; the rest comes to the next one.
            delivered.push(...page.changes);
            const { opened, through } = page;
            page.close();
            page = new Page(active.server).open(opened === null ? 0 : through);
            for (const query of queries) page.subscribe(query);
            reach.reach("a reconnect");
          } else if (act === 3) await publicationTurn();
        }
        page.take();
        const { path } = active.h;
        const pin = path.pin();
        try {
          const last = await path.keyChanges.last(pin);
          await until(() => page.through === last);
          delivered.push(...page.changes);
          const stored: KeyChange[] = [];
          for (let ordinal = 0, more = true; more;) {
            const read = await path.keyChanges.after(pin, ordinal);
            for (const run of read.runs) stored.push(...readKeyChanges(run));
            ({ more } = read);
            ordinal = read.through;
          }
          expect(delivered).toEqual(stored);
          if (stored.some(({ table }) => table === "c")) reach.reach("keys that hold a reference");
        } finally {
          pin.release();
        }
        await until(() => {
          const stats = engine.live?.stats;
          return stats?.dirty === 0 && stats.running === 0 && stats.waiting === 0;
        });
        for (const [k, query] of queries.entries()) {
          const { rows } = { rows: (await client.query(query)).rows() };
          const shown = page.results.filter(({ seq }) => seq === KEYS + 1 + k).at(-1);
          if (shown === undefined) throw new Error("No result was sent");
          expect(rowsOf(shown)).toBe(rows.length);
        }
        expect((await client.query(queries[2] ?? "")).rows()).toHaveLength(1);
        page.close();
      });
    }, 60_000);

  it("ends for a page that takes nothing for a minute, and gives all memory back", async () => {
    let bytes = 0;
    let ended = 0;
    let dropped = 0;
    const run = {
      tableId: 1,
      table: "p",
      columns: [],
      ordinals: Float64Array.of(1),
      count: 1,
      from: [],
      to: [],
      bytes: 1024,
    };
    const stream = new KeyStream(
      {
        view: () => ({
          lsn: 1,
          last: () => 1,
          after: (ordinal) =>
            Promise.resolve({
              through: 1,
              more: false,
              gap: false,
              runs: ordinal < 1 ? [run] : [],
            }),
          release: () => undefined,
        }),
        started: () => undefined,
        durable: () => null,
        charge: (n) => {
          bytes += n;
          return true;
        },
        free: (n) => {
          bytes -= n;
        },
        resumed: () => undefined,
        ended: () => ended++,
      },
      {
        opened: () => undefined,
        send: () => undefined,
        failed: (error) => {
          throw error;
        },
        dropped: () => dropped++,
      },
      0,
    );
    expect(await stream.sent(1)).toBe(true);
    expect(bytes).toBeGreaterThan(0);
    stream.poll(performance.now() + LIVE_UNACKED_DROP_MS - 1_000);
    expect(dropped).toBe(0);
    stream.poll(performance.now() + LIVE_UNACKED_DROP_MS);
    expect({ bytes, dropped, ended }).toEqual({ bytes: 0, dropped: 1, ended: 1 });
  });
});

describe("live queries by an old key", () => {
  it("follow a later rekey, merge or moved end, and stay when the key expires", async () => {
    let now = 1_000;
    await withOwner(
      async ({ client, engine, h }, sql) => {
        await sql(
          "CREATE TABLE p (id INTEGER PRIMARY KEY, v TEXT)",
          "CREATE TABLE c (n INTEGER PRIMARY KEY, p INTEGER REFERENCES p (id))",
          "INSERT INTO p VALUES (-1, 'a'), (5, 'b'), (6, 'c')",
          "INSERT INTO c VALUES (1, -1), (2, 5)",
          "CREATE TABLE q (id INTEGER PRIMARY KEY)",
          "INSERT INTO q VALUES (1)",
        );
        const queries = [
          "SELECT id, v FROM p WHERE id = -1",
          "SELECT n FROM c WHERE p = -1 ORDER BY n",
          "SELECT v FROM p WHERE id IN (-1, 6) ORDER BY v",
        ];
        const shown = new Map<string, unknown[][]>();
        for (const query of queries)
          client.subscribeLive(query, [], {
            onResult(result) {
              shown.set(query, result.rows());
            },
            onError(error) {
              throw error;
            },
          });
        const expected = async (...rows: unknown[][][]) => {
          await until(
            () => JSON.stringify(queries.map((q) => shown.get(q))) === JSON.stringify(rows),
          );
        };
        await expected([[-1, "a"]], [[1]], [["a"], ["c"]]);
        await sql("UPDATE p SET id = 2 WHERE id = -1");
        await expected([[2, "a"]], [[1]], [["a"], ["c"]]);
        await sql("UPDATE p SET id = 3 WHERE id = 2");
        await expected([[3, "a"]], [[1]], [["a"], ["c"]]);
        // Nothing of it is in the results' own tables: only what -1 leads to changes.
        await sql("UPDATE p SET id = CASE id WHEN 3 THEN 6 ELSE 3 END WHERE id IN (3, 6)");
        await expected([[6, "a"]], [[1]], [["a"]]);
        now += 5_000;
        const stays = async () => {
          await publicationTurn();
          expect(engine.live?.stats.dirty).toBe(0);
          await expected([[6, "a"]], [[1]], [["a"]]);
        };
        await stays();
        // Neither a change of another table's keys nor clean-up is one of theirs.
        await sql("UPDATE q SET id = 2");
        await stays();
        await h.path.compact();
        await stays();
        await sql("UPDATE p SET v = 'z' WHERE id = 5");
        await expected([], [[1]], [["a"]]);
      },
      { now: () => now, retentionMs: 1_000 },
    );
  });
});

describe("rows that changed their key where no forwards are stored", () => {
  const cases: ReadonlyArray<
    readonly [string, readonly string[], ReadonlyArray<[number, number]>]
  > = [
    ["a rekey", ["UPDATE t SET id = 10 WHERE id = 1"], [[1, 10]]],
    [
      "rekeys that follow each other",
      ["UPDATE t SET id = 10 WHERE id = 1", "UPDATE t SET id = 11 WHERE id = 10"],
      [
        [1, 10],
        [10, 11],
      ],
    ],
    ["a swap", ["UPDATE t SET id = 3 - id WHERE id < 3"], []],
    ["a shift", ["UPDATE t SET id = id + 1"], [[1, 2]]],
    [
      "a rekey undone",
      [
        "BEGIN",
        "SAVEPOINT s",
        "UPDATE t SET id = 10 WHERE id = 1",
        "ROLLBACK TO s",
        "UPDATE t SET v = 9 WHERE id = 2",
        "COMMIT",
      ],
      [],
    ],
    ["no rekey", ["UPDATE t SET v = 5"], []],
  ];
  it.each(cases)("%s", async (_name, statements, expected) => {
    await withOwner(async ({ engine, server }, sql) => {
      await sql(
        "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)",
        "INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)",
      );
      const page = new Page(server).open();
      page.subscribe("SELECT id, v FROM t ORDER BY id");
      await until(() => page.results.length === 1);
      await sql("BEGIN", ...statements.filter((s) => s !== "BEGIN" && s !== "COMMIT"), "COMMIT");
      await until(() => page.results.length === 2);
      const { reset = false, rekeys = [] } = page.results[1] ?? {};
      const seen = changedKeys({ reset, rekeys });
      expect(seen).toEqual({
        reset: false,
        from: expected.map(([from]) => from),
        to: expected.map(([, to]) => to),
      });
      expect(page.opened).toBe(0);
      expect(page.changes).toEqual([]);
      expect(engine.live?.feed.rekeyBytes ?? 0).toBeLessThan(8 * 1024);
      page.close();
    }, WITHOUT_FORWARDS);
  });

  it("starts the results over when one commit changes more keys than are kept", async () => {
    await withOwner(async ({ engine, server }, sql) => {
      await sql(
        "CREATE TABLE t (id INTEGER PRIMARY KEY)",
        "INSERT INTO t SELECT i FROM generate_series(1, 20000) AS s (i)",
      );
      const page = new Page(server).open();
      page.subscribe("SELECT count(*), max(id) FROM t");
      await until(() => page.results.length === 1);
      await sql("UPDATE t SET id = id + 100000 WHERE id <= 500");
      await until(() => page.results.length === 2);
      expect(page.results[1]?.reset).toBe(false);
      expect(page.results[1]?.rekeys?.reduce((sum, { count }) => sum + count, 0)).toBe(500);
      await sql("UPDATE t SET id = id + 1000000");
      await until(() => page.results.length === 3);
      expect(page.results[2]).toMatchObject({ reset: true, rekeys: [] });
      expect(engine.live?.feed.rekeyBytes ?? 0).toBeLessThanOrEqual(REKEY_BYTES);
      page.close();
    }, WITHOUT_FORWARDS);
  });
});
