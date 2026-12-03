/**
 * The slot window with a real wait inside `begin()` (#69 r4 review, the reviewer's r4-slot probe):
 * merges stall writers at two level-0 runs (`merges: { fanIn: 2, stallRuns: 2 }`) and every merge
 * read is held, so a writer that takes the slot waits in begin()'s merge-stall loop, claimed, with
 * no transaction yet. PostgreSQL: B1's DDL holds its lock from its analysis, so B2, sent after it
 * and naming what B1 creates, waits for it and is served (PGlite, run in arrival order).
 *
 * S1 and S2 count a writer that took the slot for DDL: what it will run (`BeginOptions.statements`,
 * the claimed branch of `WritePath.holderStatements`) is what B2 reads its locks from; S3 counts one
 * planned on its turn (its text passed the same way); S4 is the control: a plain INSERT in the
 * stall takes RowExclusive on t, which a second INSERT's does not conflict with, so a typo behind
 * it is answered at once (owner/locks.ts).
 */
import { expect, it } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { Governor } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness } from "../write/test-support.js";

const code = (e: unknown) =>
  String((e as { sqlState?: string } | null)?.sqlState ?? (e as Error | null)?.name);
const answer = (client: ProtocolClient, sql: string): Promise<string> =>
  client.query(sql).then(
    (r) => `ok ${JSON.stringify(r.rows())}`,
    (e: unknown) => code(e),
  );
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const within = (pending: Promise<string>, ms: number) =>
  Promise.race([pending, sleep(ms).then(() => "pending")]);

async function stalled<T>(
  body: (x: {
    readonly clients: readonly ProtocolClient[];
    readonly h: Harness;
    readonly hold: () => void;
    readonly release: () => void;
    /** Merge reads waiting at the held gate now. */
    readonly heldReads: () => number;
  }) => Promise<T>,
): Promise<T> {
  Governor.stallAfterMs = 5_000;
  const h = new Harness("strict", "memory", 4, undefined, { merges: { fanIn: 2, stallRuns: 2 } });
  await h.open();
  let holding = false;
  let open: () => void = () => undefined;
  let gate: Promise<void> = Promise.resolve();
  const space = h.space as unknown as {
    read(refs: unknown, options?: unknown): Promise<unknown>;
  };
  const read = space.read.bind(space);
  let waitingReads = 0;
  space.read = async (refs, options) => {
    const label = (options as { budget?: { label?: string } } | undefined)?.budget?.label ?? "";
    if (holding && label.startsWith("merge")) {
      waitingReads++;
      try {
        await gate;
      } finally {
        waitingReads--;
      }
    }
    return read(refs, options);
  };
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor: h.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "slot", epoch: 1, build: "test" });
  const ports: MessagePort[] = [];
  const clients: ProtocolClient[] = [];
  for (let k = 0; k < 4; k++) {
    const { port1, port2 } = new MessageChannel();
    ports.push(port1, port2);
    server.accept(port1);
    const client = new ProtocolClient();
    await client.connect(port2);
    clients.push(client);
  }
  try {
    return await body({
      clients,
      h,
      hold: () => {
        holding = true;
        gate = new Promise<void>((resolve) => {
          open = resolve;
        });
      },
      release: () => {
        holding = false;
        open();
      },
      heldReads: () => waitingReads,
    });
  } finally {
    holding = false;
    open();
    Governor.stallAfterMs = null;
    for (const client of clients) client.close();
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    for (const port of ports) port.close();
    await engine.close();
    await h.close();
  }
}

/** Writes until the write path reports backpressure (level 0 at the stall bound), merges held. */
async function fill(a: ProtocolClient, h: Harness): Promise<void> {
  for (let i = 0; i < 40; i++) {
    if (h.path.stats().backpressure) return;
    await answer(
      a,
      `INSERT INTO t VALUES (${String(2 * i)}, ${String(2 * i)}, 'x'), (${String(2 * i + 1)}, ${String(2 * i + 1)}, 'x')`,
    );
    for (let w = 0; w < 20 && !h.path.stats().backpressure; w++) await sleep(5);
  }
  throw new Error("never reached backpressure");
}

const T = "CREATE TABLE t (id integer PRIMARY KEY, k integer, v text)";

it.each([
  {
    name: "S1 B1 ALTER ADD COLUMN c in begin's merge stall; B2 INSERT (c)",
    b1: "ALTER TABLE t ADD COLUMN c integer",
    b2: "INSERT INTO t (id, k, c) VALUES (1000, 1000, 5)",
    check: "SELECT c FROM t WHERE id = 1000",
    rows: "ok [[5]]",
  },
  {
    name: "S2 B1 CREATE UNIQUE INDEX on k in the stall; B2 upsert ON CONFLICT (k)",
    b1: "CREATE UNIQUE INDEX t_k ON t (k)",
    b2: "INSERT INTO t (id, k, v) VALUES (1000, 1, 'y') ON CONFLICT (k) DO NOTHING",
    check: "SELECT count(*) FROM t WHERE id = 1000",
    rows: "ok [[0]]",
  },
])(
  "counts a writer in begin's merge stall that took the slot for DDL: $name",
  async (c) => {
    await stalled(async ({ clients: [a, , b1, b2], h, hold, release }) => {
      if (a === undefined || b1 === undefined || b2 === undefined) throw new Error("clients");
      await answer(a, T);
      hold();
      await fill(a, h);
      const first = answer(b1, c.b1);
      await sleep(30);
      // B1 holds the slot in begin()'s stall: no transaction yet, nothing queued.
      expect(await within(first, 20)).toBe("pending");
      expect(h.path.waitingWriters).toBe(0);
      const second = answer(b2, c.b2);
      expect(await within(second, 200), "B2 waits for B1's DDL").toBe("pending");
      // What B2 read B1's locks from.
      expect(h.path.holderStatements).toEqual([c.b1]);
      release();
      expect(await first).toMatch(/^ok/u);
      expect(await second).toMatch(/^ok/u);
      expect(await answer(a, c.check)).toBe(c.rows);
    });
  },
  120_000,
);

it("counts a writer planned on its turn that will change the catalog (S3)", async () => {
  await stalled(async ({ clients: [a, b0, b1, b2], h }) => {
    if (a === undefined || b0 === undefined || b1 === undefined || b2 === undefined)
      throw new Error("clients");
    await answer(a, T);
    // B1 is planned on its turn behind b0's open ADD c; once b0 commits, B1's begin() is held
    // after it returns, before its RENAME lands.
    const path = h.path;
    const begin = path.begin.bind(path);
    let go!: () => void;
    const gate = new Promise<void>((resolve) => {
      go = resolve;
    });
    let entered!: () => void;
    const inside = new Promise<void>((resolve) => {
      entered = resolve;
    });
    let n = 0;
    path.begin = async (options) => {
      const tx = await begin(options);
      if (++n === 2) {
        entered();
        await gate;
      }
      return tx;
    };
    try {
      await answer(a, "SELECT 1");
      await answer(b0, "BEGIN");
      await answer(b0, "ALTER TABLE t ADD COLUMN c integer");
      const first = answer(b1, "ALTER TABLE t RENAME COLUMN c TO d");
      await sleep(30);
      await answer(b0, "COMMIT");
      await inside;
      const second = answer(b2, "INSERT INTO t (id, k, d) VALUES (1000, 1000, 5)");
      expect(await within(second, 200), "B2 waits for B1's RENAME").toBe("pending");
      go();
      expect(await first).toMatch(/^ok/u);
      expect(await second).toMatch(/^ok/u);
      expect(await answer(a, "SELECT d FROM t WHERE id = 1000")).toBe("ok [[5]]");
    } finally {
      go();
      path.begin = begin;
    }
  });
}, 120_000);

it("answers a typo at once behind a plain INSERT in begin's merge stall (S4)", async () => {
  await stalled(async ({ clients: [a, , b1, b2], h, hold, release }) => {
    if (a === undefined || b1 === undefined || b2 === undefined) throw new Error("clients");
    await answer(a, T);
    hold();
    await fill(a, h);
    const first = answer(b1, "INSERT INTO t VALUES (1000, 1000, 'z')");
    await sleep(30);
    expect(await within(answer(b2, "INSERT INTO t (id, k, nope) VALUES (1001, 1, 5)"), 200)).toBe(
      "42703",
    );
    expect(h.path.holderStatements).toEqual(["INSERT INTO t VALUES (1000, 1000, 'z')"]);
    release();
    expect(await first).toMatch(/^ok/u);
  });
}, 120_000);

it("a writer cancelled in begin's merge stall rejects with its own reason at once (S5)", async () => {
  await stalled(async ({ clients: [a], h, hold, release, heldReads }) => {
    if (a === undefined) throw new Error("clients");
    await answer(a, T);
    hold();
    await fill(a, h);
    // #69 r6 P2: the merge it waits on stays pending (its reads are held); the cancellation must
    // not wait for it (BeginOptions.signal covers backpressure).
    const stop = new AbortController(),
      reason = new Error("cancelled in the merge stall");
    const first = h.path.begin({
      signal: stop.signal,
      statements: ["ALTER TABLE t ADD COLUMN c integer"],
    });
    const outcome = first.then(
      (tx) => {
        tx.rollback();
        return "served";
      },
      (error: unknown) => error,
    );
    // It holds the slot (taken at once: nothing else wants it) and waits in the merge stall: a
    // merge read is held at the gate, and the writer is still in begin().
    const deadline = Date.now() + 5_000;
    while (heldReads() === 0) {
      if (Date.now() > deadline) throw new Error("no merge was held");
      await sleep(1);
    }
    expect(await Promise.race([outcome, sleep(50).then(() => "pending")])).toBe("pending");
    const successor = h.path.begin();
    stop.abort(reason);
    const settled = await Promise.race([outcome, sleep(500).then(() => "pending")]);
    expect(settled, "the cancelled writer, the merge still held").toBe(reason);
    // The slot went on to the next writer, which waits in the stall in turn until the merge goes.
    expect(
      await Promise.race([successor.then(() => "served"), sleep(50).then(() => "pending")]),
    ).toBe("pending");
    release();
    (await successor).rollback();
  });
}, 120_000);
