/**
 * A mutation cancelled before its client first connects is not committed when the client
 * connects, through the facade or the protocol client, and a handshake cancelled before the owner
 * attaches does not accept the owner's later welcome (#84 round 3 review).
 *
 * Round 4 (#84 round 4 review): a statement aborted while the client clones its parameters (a
 * getter on them aborts) is never sent, connected or not, and calls cancelled before the first
 * connection, a callback transaction among them, settle with the caller's reason at once.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only listener count.
import { getEventListeners } from "node:events";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the lifetime check.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the lifetime check.
import { runInNewContext } from "node:vm";
import { expect, it, vi } from "vitest";
import { ownedSignal } from "../signals.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
const turn = () => new Promise((r) => setImmediate(r));
function need<T>(value: T | undefined): T {
  if (value === undefined) throw new Error("missing");
  return value;
}
it.each(["facade", "protocol"])(
  "an unsent %s mutation stays cancelled on first connect",
  async (entry) => {
    const o = await publicOwner(),
      client = new ProtocolClient(),
      ports = new MessageChannel();
    const other = new MinnowDatabaseClient(o.client, {
      ready: Promise.resolve(),
    });
    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    try {
      await other.execute("CREATE TABLE q(id int PRIMARY KEY)");
      const a = new AbortController();
      a.signal.addEventListener("abort", (e) => e.stopImmediatePropagation(), {
        once: true,
      });
      const sql = "INSERT INTO q VALUES (1)";
      const result = (
        entry === "facade"
          ? db.execute(sql, [], { signal: a.signal })
          : client.query(sql, [], { signal: a.signal, mutation: true })
      ).then(
        () => "committed",
        (e: unknown) => e,
      );
      a.abort(new Error("caller"));
      const first = await Promise.race([result, turn().then(() => "pending")]);
      o.server.accept(ports.port2);
      await client.connect(ports.port1);
      const terminal = await result,
        rows = Number(need((await other.query("SELECT count(*) n FROM q")).rows()[0]).n);
      console.log({
        entry,
        first: first === a.signal.reason ? "caller" : first,
        terminal: terminal === a.signal.reason ? "caller" : terminal,
        rows,
      });
      expect(rows).toBe(0);
    } finally {
      client.close();
      ports.port1.close();
      ports.port2.close();
      await o.close();
      expect(o.core.harness.governor.usedBytes).toBe(0);
    }
  },
);
it("cancelling a handshake before the owner attaches does not accept its later welcome", async () => {
  const o = await publicOwner(),
    client = new ProtocolClient(),
    ports = new MessageChannel(),
    a = new AbortController();
  try {
    a.signal.addEventListener("abort", (e) => e.stopImmediatePropagation(), {
      once: true,
    });
    const p = client.connect(ports.port1, a.signal).then(
      () => "connected",
      (e: unknown) => (e as { code?: unknown }).code,
    );
    a.abort();
    await turn();
    o.server.accept(ports.port2);
    expect(await p).not.toBe("connected");
  } finally {
    client.close();
    ports.port1.close();
    ports.port2.close();
    await o.close();
  }
});

it.each([false, true])(
  "an abort during parameter capture sends nothing (stopped listener: %s)",
  async (stopped) => {
    const o = await publicOwner();
    const db = new MinnowDatabaseClient(o.client, { ready: Promise.resolve() });
    const caller = new AbortController(),
      reason = new Error("cancelled while preparing input");
    if (stopped)
      caller.signal.addEventListener("abort", (e) => e.stopImmediatePropagation(), { once: true });
    try {
      await db.execute("CREATE TABLE t(id int PRIMARY KEY)");
      const post = vi.spyOn(o.channel.port1, "postMessage");
      const params: number[] = [1];
      Object.defineProperty(params, 0, {
        enumerable: true,
        get() {
          caller.abort(reason);
          return 1;
        },
      });
      const result: unknown = await db
        .execute("INSERT INTO t VALUES ($1)", params, { signal: caller.signal })
        .catch((e: unknown) => e);
      const sent = post.mock.calls.map(([message]) => (message as { t?: string }).t);
      post.mockRestore();
      expect(sent, "no request posted").not.toContain("statement");
      expect(result, "the caller's reason, itself").toBe(reason);
      expect((await db.query("SELECT id FROM t")).rows(), "nothing written").toEqual([]);
    } finally {
      await o.close();
    }
    expect(o.core.harness.governor.usedBytes).toBe(0);
  },
);

it.each([false, true])(
  "calls cancelled before the first connection settle with the caller's reason (stopped listener: %s)",
  async (stopped) => {
    const client = new ProtocolClient();
    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    const caller = new AbortController(),
      reason = new Error("application closed");
    if (stopped) caller.signal.addEventListener("abort", (e) => e.stopImmediatePropagation());
    const options = { signal: caller.signal };
    let entered = 0;
    const calls: Record<string, Promise<unknown>> = {
      select: db.query("SELECT 1", [], options),
      insert: db.execute("INSERT INTO t VALUES (2)", [], options),
      update: db.execute("UPDATE t SET id = 3", [], options),
      delete: db.execute("DELETE FROM t", [], options),
      ddl: db.execute("CREATE TABLE t(id int)", [], options),
      prepare: db.prepare("SELECT 1", options),
      cursor: db.cursor("SELECT 1", [], options).next(),
      transaction: db.transaction(async () => {
        entered++;
        await Promise.resolve();
      }, options),
    };
    const status: Record<string, string> = {};
    for (const [key, call] of Object.entries(calls))
      call.then(
        () => (status[key] = "success"),
        (e: unknown) => (status[key] = e === reason ? "caller" : String(e)),
      );
    caller.abort(reason);
    await turn();
    await turn();
    const early = { ...status };
    // Nothing left waiting for an owner that never connected (#84 round 4 review: the
    // transaction's ROLLBACK was).
    const pending = client.pendingCount;
    client.close();
    await Promise.allSettled(Object.values(calls));
    expect(entered, "the transaction's callback never ran").toBe(0);
    expect(early).toEqual(Object.fromEntries(Object.keys(calls).map((k) => [k, "caller"])));
    expect(pending, "requests left pending").toBe(0);
  },
);

it("a handshake refused because its signal was already aborted keeps nothing alive", async () => {
  // #84 round 5 review, P2: the client listened on the aborted signal, then refused without the
  // listener ever running or being removed; 24 refused connects kept 24 listeners and 24 closed
  // clients reachable.
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  const caller = AbortSignal.abort(new Error("retired"));
  const refs: Array<WeakRef<ProtocolClient>> = [];
  const refuse = async (): Promise<void> => {
    const client = new ProtocolClient(),
      channel = new MessageChannel();
    refs.push(new WeakRef(client));
    try {
      await expect(client.connect(channel.port1, caller)).rejects.toThrow();
    } finally {
      client.close();
      channel.port2.close();
    }
  };
  for (let i = 0; i < 24; i++) await refuse();
  for (let i = 0; i < 12; i++) {
    await turn();
    gc();
  }
  expect(getEventListeners(ownedSignal(caller), "abort").length, "engine listeners").toBe(0);
  expect(getEventListeners(caller, "abort").length, "listeners on the caller's signal").toBe(0);
  expect(refs.filter((ref) => ref.deref() !== undefined).length, "clients reachable").toBe(0);
});

it("a client abandoned with a request waiting under a caller's signal is collected", async () => {
  // #84 round 8 review, P1: the client's listener for a request's signal sat on that signal's
  // owned follower, a native composite Node keeps while it has a listener and may still abort
  // (`gcPersistentSignals`). The listener reaches the client, the client its request and the
  // request the caller's signal, so 24 abandoned clients and their 1 MiB payloads all stayed
  // alive (main: none). The engine now never listens on a composite (next/signals.ts `Follower`).
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  const clients: Array<WeakRef<ProtocolClient>> = [],
    payloads: Array<WeakRef<object>> = [];
  const abandon = (): void => {
    const client = new ProtocolClient();
    const payload = { bytes: new Uint8Array(1 << 20) };
    Object.assign(client, { payload });
    void client.query("SELECT 1", [], { signal: new AbortController().signal }).catch(() => {
      // Never settles: the client is abandoned.
    });
    clients.push(new WeakRef(client));
    payloads.push(new WeakRef(payload));
  };
  for (let i = 0; i < 24; i++) abandon();
  for (let i = 0; i < 12; i++) {
    await turn();
    gc();
  }
  expect({
    clients: clients.filter((ref) => ref.deref() !== undefined).length,
    payloads: payloads.filter((ref) => ref.deref() !== undefined).length,
  }).toEqual({ clients: 0, payloads: 0 });
});

it.each(["refused handshake", "request pending at close"])(
  "a kept rejection of a %s keeps no closed client",
  async (kind) => {
    // #84 round 8 review, P3: V8 keeps an unformatted stack's receivers, the client among them,
    // for as long as the caller keeps the error. Round 8 formatted the handshake's supersession,
    // abort and close rejections; a refusal (`ConnectionRefusedError`) and the rejections of
    // requests pending at `close()` each kept 24 of 24 closed clients.
    setFlagsFromString("--expose-gc");
    const gc = runInNewContext("gc") as () => void;
    const owner = await publicOwner();
    const refs: Array<WeakRef<ProtocolClient>> = [],
      errors: unknown[] = [];
    try {
      // Each in a call of its own, so no frame of this one keeps the last client.
      const cycle = async (): Promise<void> => {
        const client = new ProtocolClient(kind === "refused handshake" ? { protocol: 9999 } : {});
        refs.push(new WeakRef(client));
        if (kind === "refused handshake") {
          const channel = new MessageChannel();
          owner.server.accept(channel.port2);
          await client.connect(channel.port1).catch((error: unknown) => errors.push(error));
          client.close();
          channel.port2.close();
        } else {
          // Never connected: the request waits in the client until `close()` rejects it.
          const pending = client.query("SELECT 1").catch((error: unknown) => errors.push(error));
          client.close();
          await pending;
        }
      };
      for (let i = 0; i < 24; i++) await cycle();
      for (let i = 0; i < 12; i++) {
        await turn();
        gc();
      }
      expect(errors, "rejections kept").toHaveLength(24);
      expect(refs.filter((ref) => ref.deref() !== undefined).length, "clients reachable").toBe(0);
    } finally {
      await owner.close();
    }
  },
);

it("a signal getter that closes the client keeps nothing for the caller's signal", async () => {
  // #84 round 9 review, P3 (main the same): `#request` read `options.signal` again after
  // registering the request. A getter that closed the client on a later read settled the request,
  // and the next read bound a listener for it on the caller's signal's follower, which nothing
  // removed: 24 of 24 closed clients stayed reachable while the caller's signal lived.
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  const owner = await publicOwner();
  const caller = new AbortController(); // Kept for the whole test, as an app's signal is.
  const refs: Array<WeakRef<ProtocolClient>> = [],
    outcomes = new Set<string>();
  try {
    const cycle = async (closeAt: number): Promise<void> => {
      const client = new ProtocolClient(),
        channel = new MessageChannel();
      Object.assign(client, { payload: new Uint8Array(1 << 20) });
      refs.push(new WeakRef(client));
      owner.server.accept(channel.port2);
      await client.connect(channel.port1);
      let reads = 0;
      const options = {
        get signal() {
          if (++reads === closeAt) client.close();
          return caller.signal;
        },
      } as { signal?: AbortSignal };
      outcomes.add(
        await client.query("SELECT 1", [], options).then(
          () => "resolved",
          (error: unknown) => (error as Error).name,
        ),
      );
      channel.port2.close();
    };
    // The close at the getter's first read, and at a second read if there is one.
    for (let i = 0; i < 24; i++) await cycle(1 + (i % 2));
    for (let i = 0; i < 12; i++) {
      await turn();
      gc();
    }
    expect(getEventListeners(ownedSignal(caller.signal), "abort").length, "engine listeners").toBe(
      0,
    );
    expect(refs.filter((ref) => ref.deref() !== undefined).length, "clients reachable").toBe(0);
    expect([...outcomes].every((name) => name === "ClientClosedError" || name === "resolved")).toBe(
      true,
    );
  } finally {
    await owner.close();
  }
});

it("a kept rejection of a mutation given up on keeps no closed client", async () => {
  // #84 round 9 review, P3 (main the same): `giveUp` rejected a sent mutation with an
  // `OutcomeUnknownError`, and its cause, made in `giveUp` with unformatted stacks. V8 keeps an
  // unformatted stack's receivers, so 24 of 24 closed clients stayed reachable while their
  // callers kept the rejections.
  setFlagsFromString("--expose-gc");
  const gc = runInNewContext("gc") as () => void;
  const owner = await publicOwner();
  const refs: Array<WeakRef<ProtocolClient>> = [],
    errors: unknown[] = [];
  try {
    const cycle = async (): Promise<void> => {
      // client <-> relay <-> owner; the relay swallows statements, so one stays sent, unanswered.
      const a = new MessageChannel(),
        b = new MessageChannel();
      a.port2.onmessage = (event: MessageEvent<{ t: string }>) => {
        if (event.data.t !== "statement") b.port1.postMessage(event.data);
      };
      b.port1.onmessage = (event: MessageEvent) => {
        a.port2.postMessage(event.data);
      };
      const client = new ProtocolClient();
      refs.push(new WeakRef(client));
      owner.server.accept(b.port2);
      await client.connect(a.port1);
      const work = client
        .query("INSERT INTO nowhere VALUES (1)", [], { mutation: true })
        .catch((error: unknown) => error);
      await turn();
      client.giveUp("unit test");
      errors.push(await work);
      client.close();
      a.port2.close();
      b.port1.close();
    };
    for (let i = 0; i < 24; i++) await cycle();
    for (let i = 0; i < 12; i++) {
      await turn();
      gc();
    }
    expect(new Set(errors.map((error) => (error as Error).name))).toEqual(
      new Set(["OutcomeUnknownError"]),
    );
    expect(refs.filter((ref) => ref.deref() !== undefined).length, "clients reachable").toBe(0);
  } finally {
    await owner.close();
  }
});
