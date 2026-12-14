/**
 * Client request delivery. A prepared handle's release follows the requests issued before it that
 * use the handle (#84 round 7 review, P2: posted at once, it overtook an execution, which failed
 * with "Prepared statement 1 does not exist"). Law: next/README.md (a client's statements are a
 * sequence, delivered in issue order).
 *
 * A request is registered before its options are read, so caller code in an option getter (a
 * release, a close) sees it pending (#84 round 8 review, P3).
 *
 * Gaps closed here for #84b:
 * - An INSERT cancelled before (or during) a replacement connection's welcome never commits there
 *   (the client marks retried cancelled requests `cancelled: true`, and the owner consults the
 *   ledger first so an already-committed write still replays exactly once while an uncommitted one
 *   settles as cancelled without executing).
 * - An INSERT whose signal aborts while the client copies it to the port never commits (`ready`
 *   and `before the first connect`): the owner records out-of-order `cancel` seqs in a bounded
 *   `#voidedSeqs` set pruned by `resolvedThrough`.
 *
 * Remaining pinned gaps (`it.fails`):
 * - #84b: A request issued while an earlier numbered request binds its options is stored second:
 *   the row stores 21, where issue order gives 12 (the port receives [2, 1]).
 * - #84c: the facade copies a call's parameters before the client numbers the call, so a call that
 *   a parameter getter issues is numbered first, and stores 21 where issue order gives 12 (#84
 *   round 8 review, P2; numbering at entry needs a reserved seq that the release deferral and
 *   every refusal path honour).
 */
import { expect, it } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { taskClock } from "../task.js";
import { publicOwner } from "./public-owner.test.fixture.js";

/** Keeps single-row INSERTs from yielding at the 0.5 ms wall-clock slice under CI CPU contention,
 * which otherwise lets the trailing post-send `cancel` overtake the #84b leaked INSERT. */
async function withoutWallClockYields<T>(run: () => Promise<T>): Promise<T> {
  const realNow = taskClock.now;
  taskClock.now = () => 0;
  taskClock.begin();
  try {
    return await run();
  } finally {
    taskClock.now = realNow;
    taskClock.begin();
  }
}

it("releasing a prepared handle follows an execution issued before it", async () => {
  const owner = await publicOwner(),
    client = new ProtocolClient(),
    channel = new MessageChannel();
  const wire: string[] = [];
  channel.port2.addEventListener("message", (event: MessageEvent) => {
    const data = event.data as { t: string; prepared?: number | null };
    if (data.t === "unprepare") wire.push("release");
    else if (data.t === "statement") wire.push(data.prepared == null ? "outer" : "execute");
  });
  try {
    await owner.client.query("CREATE TABLE t(v int)");
    owner.server.accept(channel.port2);
    await client.connect(channel.port1);
    const statement = await client.prepare("INSERT INTO t VALUES (7)");
    const state: { executed: Promise<string> | null } = { executed: null };
    const params: number[] = [1];
    Object.defineProperty(params, 0, {
      get() {
        state.executed = client.execute(statement.id).then(
          (result) => result.summary.command,
          (error: unknown) => (error as Error).message,
        );
        client.unprepare(statement.id);
        return 1;
      },
    });
    await client.query("SELECT $1::int", params);
    expect(await state.executed, "the execution issued first").toBe("INSERT");
    expect((await owner.client.query("SELECT v FROM t")).rows()).toEqual([[7]]);
    expect(wire.indexOf("execute"), "on the wire before the release").toBeLessThan(
      wire.indexOf("release"),
    );
  } finally {
    client.close();
    channel.port2.close();
    await owner.close();
  }
});

it("#84b: an INSERT cancelled before a replacement's welcome never commits there", () =>
  withoutWallClockYields(async () => {
    const owner = await publicOwner();
    try {
      await owner.client.query("CREATE TABLE t(id int PRIMARY KEY)");
      const cycle = async (id: number): Promise<unknown> => {
        const a = new MessageChannel(),
          b = new MessageChannel(),
          client = new ProtocolClient();
        const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
        try {
          owner.server.accept(a.port2);
          await client.connect(a.port1);
          a.port2.close();
          const stop = new AbortController();
          const work = db.execute("INSERT INTO t VALUES ($1)", [id], { signal: stop.signal }).then(
            () => "committed",
            (error: unknown) => error,
          );
          // Let db.execute() post into the already-closed a.port2 (marking pending.sent = true)
          // before reconnecting and cancelling on b.
          await Promise.resolve();
          const next = client.reconnect(b.port1);
          stop.abort("cancelled");
          owner.server.accept(b.port2);
          await next;
          const outcome = await work;
          // Flush the replacement port before teardown closes b.port2 so any leaked #84b INSERT
          // actually reaches the owner instead of being dropped by port2.close() under load.
          await client.query("SELECT 1");
          return outcome;
        } finally {
          client.close();
          a.port2.close();
          b.port2.close();
        }
      };
      const outcomes: unknown[] = [];
      for (let id = 1; id <= 48; id++) outcomes.push(await cycle(id));
      expect((await owner.client.query("SELECT id FROM t")).rows(), "rows committed").toEqual([]);
      expect(outcomes.filter((outcome) => outcome === "cancelled")).toHaveLength(48);
    } finally {
      await owner.close();
    }
  }));

it.fails(
  "#84b: a request issued while an earlier one binds its options is stored after it",
  async () => {
    const owner = await publicOwner(),
      client = new ProtocolClient(),
      channel = new MessageChannel();
    try {
      await owner.client.query("CREATE TABLE t(v int)");
      await owner.client.query("INSERT INTO t VALUES (0)");
      owner.server.accept(channel.port2);
      await client.connect(channel.port1);
      const sql = "UPDATE t SET v = 10 * v + $1";
      const state: { second: Promise<unknown> | null } = { second: null };
      // The option getter runs while the first request binds its signal, after it is numbered.
      const options = {
        get signal() {
          if (client.pendingCount === 1 && state.second === null)
            state.second = client.query(sql, [2]);
          return undefined;
        },
      } as unknown as { signal?: AbortSignal };
      const first = client.query(sql, [1], options);
      await Promise.all([first, state.second]);
      expect((await owner.client.query("SELECT v FROM t")).rows(), "issue order's value").toEqual([
        [12],
      ]);
    } finally {
      client.close();
      channel.port2.close();
      await owner.close();
    }
  },
);

for (const mode of ["ready", "before the first connect"] as const)
  it(`#84b: an INSERT cancelled while the client copies it never commits (${mode})`, () =>
    withoutWallClockYields(async () => {
      const owner = await publicOwner();
      try {
        await owner.client.query("CREATE TABLE t(v int)");
        const outcomes: unknown[] = [];
        for (let i = 1; i <= 48; i++) {
          const client = new ProtocolClient(),
            channel = new MessageChannel(),
            stop = new AbortController();
          // The port's copy of the parameters runs this getter, after the client marked it sent.
          const params: number[] = [i];
          Object.defineProperty(params, 0, {
            get() {
              stop.abort("cancelled");
              return i;
            },
          });
          try {
            owner.server.accept(channel.port2);
            if (mode === "ready") await client.connect(channel.port1);
            const work = client
              .query("INSERT INTO t VALUES ($1)", params, { signal: stop.signal, mutation: true })
              .then(
                () => "committed",
                (error: unknown) => error,
              );
            if (mode !== "ready") await client.connect(channel.port1);
            outcomes.push(await work);
            // Flush the port before teardown closes channel.port2 so any leaked #84b INSERT
            // actually reaches the owner instead of being dropped by port2.close() under load.
            await client.query("SELECT 1");
          } finally {
            client.close();
            channel.port2.close();
          }
        }
        expect((await owner.client.query("SELECT v FROM t")).rows(), "rows committed").toEqual([]);
        expect(outcomes.filter((outcome) => outcome === "cancelled")).toHaveLength(48);
      } finally {
        await owner.close();
      }
    }));

it.fails(
  "#84c: a facade call issued by an earlier call's parameter capture is stored after it",
  async () => {
    const owner = await publicOwner(),
      client = new ProtocolClient(),
      channel = new MessageChannel();
    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    try {
      await owner.client.query("CREATE TABLE t(v int)");
      await owner.client.query("INSERT INTO t VALUES (0)");
      owner.server.accept(channel.port2);
      await client.connect(channel.port1);
      const sql = "UPDATE t SET v = 10 * v + $1";
      const state: { second: Promise<unknown> | null } = { second: null };
      // The facade's copy of the parameters runs this getter, before the client numbers the call.
      const params: number[] = [1];
      Object.defineProperty(params, 0, {
        get() {
          state.second ??= db.execute(sql, [2]);
          return 1;
        },
      });
      await Promise.all([db.execute(sql, params), state.second]);
      expect((await owner.client.query("SELECT v FROM t")).rows(), "issue order's value").toEqual([
        [12],
      ]);
    } finally {
      client.close();
      channel.port2.close();
      await owner.close();
    }
  },
);

it("a release from an option getter follows the execution that reads it", async () => {
  const owner = await publicOwner(),
    client = new ProtocolClient(),
    channel = new MessageChannel();
  try {
    await owner.client.query("CREATE TABLE t(v int)");
    owner.server.accept(channel.port2);
    await client.connect(channel.port1);
    const statement = await client.prepare("INSERT INTO t VALUES (7)");
    const options = {
      get mutation() {
        client.unprepare(statement.id);
        return true;
      },
    };
    const outcome = await client.execute(statement.id, [], 0, -1, options).then(
      (result) => result.summary.command,
      (error: unknown) => (error as Error).message,
    );
    expect(outcome, "the execution numbered before the release").toBe("INSERT");
    expect((await owner.client.query("SELECT v FROM t")).rows()).toEqual([[7]]);
  } finally {
    client.close();
    channel.port2.close();
    await owner.close();
  }
});

it("a request whose option getter closes the client settles", async () => {
  const owner = await publicOwner(),
    client = new ProtocolClient(),
    channel = new MessageChannel();
  try {
    owner.server.accept(channel.port2);
    await client.connect(channel.port1);
    const options = {
      get mutation() {
        client.close();
        return false;
      },
    };
    let outcome = "pending";
    void client.query("SELECT 1", [], options).then(
      () => (outcome = "resolved"),
      (error: unknown) => (outcome = (error as Error).name),
    );
    for (let k = 0; k < 50 && outcome === "pending"; k++)
      await new Promise<void>((resolve) => setImmediate(resolve));
    expect(outcome).toBe("ClientClosedError");
    expect(client.pendingCount).toBe(0);
  } finally {
    client.close();
    channel.port2.close();
    await owner.close();
  }
});

it("#84b: an INSERT aborted before reconnect() begins never commits on replacement", () =>
  withoutWallClockYields(async () => {
    const owner = await publicOwner();
    try {
      await owner.client.query("CREATE TABLE t(id int PRIMARY KEY)");
      const a = new MessageChannel(),
        b = new MessageChannel(),
        client = new ProtocolClient();
      const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
      try {
        owner.server.accept(a.port2);
        await client.connect(a.port1);
        a.port2.close();
        const stop = new AbortController();
        const work = db.execute("INSERT INTO t VALUES ($1)", [1], { signal: stop.signal }).then(
          () => "committed",
          (error: unknown) => error,
        );
        await Promise.resolve();
        // Abort BEFORE reconnect() is even initiated (while old port is dead).
        stop.abort("cancelled-before-reconnect");
        owner.server.accept(b.port2);
        await client.reconnect(b.port1);
        expect(await work).toBe("cancelled-before-reconnect");
        await client.query("SELECT 1");
        expect((await owner.client.query("SELECT id FROM t")).rows()).toEqual([]);
      } finally {
        client.close();
        a.port2.close();
        b.port2.close();
      }
    } finally {
      await owner.close();
    }
  }));

it("#84b: aborting before reconnect still replays committed outcome from ledger", () =>
  withoutWallClockYields(async () => {
    const owner = await publicOwner();
    try {
      await owner.client.query("CREATE TABLE t(id int PRIMARY KEY)");
      const a = new MessageChannel(),
        b = new MessageChannel(),
        client = new ProtocolClient();
      const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
      const origPost = a.port2.postMessage.bind(a.port2);
      let resolveDropped!: () => void;
      const dropped = new Promise<void>((resolve) => {
        resolveDropped = resolve;
      });
      let dropNextDone = true;
      a.port2.postMessage = (
        message: unknown,
        options?: Transferable[] | StructuredSerializeOptions,
      ) => {
        const msg = message as { t?: string; summary?: { command?: string } };
        if (dropNextDone && msg.t === "done" && msg.summary?.command === "INSERT") {
          dropNextDone = false;
          resolveDropped();
          return;
        }
        if (Array.isArray(options)) origPost(message, options);
        else origPost(message, options);
      };
      try {
        owner.server.accept(a.port2);
        await client.connect(a.port1);
        const stop = new AbortController();
        const work = db.execute("INSERT INTO t VALUES ($1)", [42], { signal: stop.signal });
        // Wait until Owner 1 actually committed the INSERT and its reply was dropped.
        await dropped;
        a.port2.close();
        // Now caller aborts BEFORE reconnecting to Owner 2.
        stop.abort("too-late");
        owner.server.accept(b.port2);
        await client.reconnect(b.port1);
        // Ledger must replay the committed outcome instead of falsely reporting cancellation!
        const result = await work;
        expect(result.replayed).toBe(true);
        expect(result.affectedRows).toBe(1);
        expect((await owner.client.query("SELECT id FROM t")).rows()).toEqual([[42]]);
      } finally {
        client.close();
        a.port2.close();
        b.port2.close();
      }
    } finally {
      await owner.close();
    }
  }));
