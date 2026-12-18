/**
 * Signals that cross to code outside the engine stay that code's, and what the engine registers
 * on them goes when its work does (#84 round 6 review, P2s). Law: next/signals.ts (no engine
 * listener on a signal code outside the engine holds; one target per consumer; work releases its
 * links when it ends) and the bounded-lifetime rule.
 *
 * - A query bound to a live decoder's signal inside `decode`, and still waiting when decode
 *   returns, follows that signal as it behaves (24 were cancelled while it stayed live), and its
 *   listener goes from where it was added (24 were left behind).
 * - Sibling readers of one stored group each get their own target: one reader's stopping listener
 *   cannot hide the next one's cancellation.
 * - The storage layer's Web Locks adapter, and the leases every backend hands out, give their
 *   callers plain signals the engine does not listen on directly.
 * - A handshake superseded before its welcome settles, and its client can be collected, also while
 *   the caller keeps the rejection (#84 round 7 review, P2: its unformatted stack kept the client).
 * - A released I/O target keeps no reference to its former parent or that parent's later reason
 *   (#84 round 7 review, P2: 64 released targets kept 64 parents and their 64 KiB reasons).
 * - A disconnected client lets go of every cancelled request's signal and body, open or closed
 *   (#84 round 7 review, P2: the outbox kept all 64 after close).
 */
// eslint-disable-next-line no-restricted-imports -- Test-only listener count.
import { getEventListeners } from "node:events";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the lifetime check.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access for the lifetime check.
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { ChunkReader } from "../page/reader.js";
import { ioLink, ownedController, ownedSignal } from "../signals.js";
import type { ChunkReads } from "../exec/scan.js";
import type { Snapshot } from "../access/snapshot.js";
import { NativeAuthority } from "../storage/native-fence.js";
import { EMPTY_IDENTITY, nextIdentity } from "../storage/owner-identity.js";
import { webLocks } from "../storage/opfs.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

function deferred(): { promise: Promise<void>; resolve: () => void } {
  let resolve: () => void = () => undefined;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

it.each(["unsubscribe", "complete"] as const)(
  "queries bound inside decode and outliving it follow the decoder's signal (%s)",
  async (mode) => {
    const owner = await publicOwner(),
      waiting = new ProtocolClient();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const pending = new MinnowDatabaseClient(waiting, { ready: Promise.resolve() });
    const decoded = deferred();
    const seen: { signal: AbortSignal | null; follower: AbortSignal | null; before: number } = {
      signal: null,
      follower: null,
      before: 0,
    };
    const outcomes: string[] = [];
    const calls: Array<Promise<void>> = [];
    const store = db.liveQuery("SELECT 1 AS id", [], {
      decode(result, target) {
        seen.signal = target;
        seen.follower = ownedSignal(target);
        seen.before = getEventListeners(seen.follower, "abort").length;
        for (let i = 0; i < 24; i++)
          calls.push(
            pending.query("SELECT 2", [], { signal: target }).then(
              () => {
                outcomes.push("ok");
              },
              (error: unknown) => {
                outcomes.push((error as { code?: string }).code ?? String(error));
              },
            ),
          );
        decoded.resolve();
        return result.rows();
      },
    });
    const channel = new MessageChannel();
    try {
      const unsubscribe = store.subscribe(() => undefined);
      await decoded.promise;
      await turn();
      expect(waiting.pendingCount, "the queries wait for a connection").toBe(24);
      const { signal, follower } = seen;
      if (signal === null || follower === null) throw new Error("decoded");
      if (mode === "unsubscribe") {
        unsubscribe();
        await turn();
        // The queries end only if the signal they were given does.
        if (signal.aborted) expect(outcomes).toHaveLength(24);
        else expect(waiting.pendingCount, "a live signal's queries still wait").toBe(24);
      } else {
        owner.server.accept(channel.port2);
        await waiting.connect(channel.port1);
        await Promise.all(calls);
        expect(outcomes, "every query served").toEqual(Array.from({ length: 24 }, () => "ok"));
        expect(
          getEventListeners(follower, "abort").length,
          "listeners left where the queries registered",
        ).toBeLessThanOrEqual(seen.before);
      }
    } finally {
      waiting.close();
      channel.port2.close();
      await Promise.all(calls);
      await store.close();
      await owner.close();
    }
  },
);

it("a pending column open gets its cancellation whatever an earlier reader's listener does", async () => {
  const core = await new StorageCore(256).open();
  const entered = deferred(),
    resume = deferred();
  const stop = new AbortController();
  const seen = { opens: 0, first: 0, second: 0, done: false };
  let pin: Snapshot | undefined, work: Promise<unknown> | undefined;
  try {
    await core.execute("CREATE TABLE t(id int PRIMARY KEY, v int)");
    await core.execute("INSERT INTO t SELECT i, i FROM generate_series(1, 4096) i");
    await core.harness.path.quiesce();
    pin = core.harness.path.pin();
    const reads: ChunkReads = {
      async open(pages, chunk, options) {
        const signal = options.signal;
        if (signal === undefined) throw new Error("a target");
        if (++seen.opens === 1)
          signal.addEventListener(
            "abort",
            (event) => {
              seen.first++;
              event.stopImmediatePropagation();
            },
            { once: true },
          );
        else if (seen.opens === 2) {
          signal.addEventListener(
            "abort",
            () => {
              seen.second++;
              resume.resolve();
            },
            { once: true },
          );
          entered.resolve();
          await resume.promise;
          seen.done = true;
          signal.throwIfAborted();
        }
        return ChunkReader.open(pages, chunk, options);
      },
    };
    const run = core.prepare("SELECT id, v FROM t").execute({
      snapshot: pin,
      statement: null,
      parameters: [],
      statementTime: 0n,
      governor: core.harness.governor,
      spill: core.spill,
      queryId: 3,
      sequences: null,
      sequenceSession: null,
      returning: "atExecuted",
      reads,
      signal: stop.signal,
    } as never);
    work = Promise.allSettled([run.results.next(), run.delivered, run.executed]);
    await entered.promise;
    stop.abort(new Error("scan ended"));
    // Bounded: cancellation propagates over a few tasks; a loaded runner may need more.
    for (let t = 0; t < 50 && (seen.second < 1 || !seen.done); t++) await turn();
    await turn(); // a second cancellation would land here and fail the exact count
    expect(seen.second, "the second reader's own cancellation").toBe(1);
    expect(seen.done, "its open ended").toBe(true);
  } finally {
    resume.resolve();
    await work;
    await turn();
    pin?.release();
    await core.close();
  }
});

it("the storage Web Locks adapter's grant carries a signal the engine does not listen on", async () => {
  const service = webLocks({
    request: (_name: string, _options: unknown, granted: (lock: unknown) => Promise<void>) =>
      Promise.resolve().then(() => granted({})),
  });
  const grant = await service.request("demo", {});
  const authority = new NativeAuthority(service, "demo", nextIdentity(EMPTY_IDENTITY, true), grant);
  try {
    expect(ownedSignal(grant.lost) === grant.lost, "an owned loss signal handed out").toBe(false);
    expect(getEventListeners(grant.lost, "abort").length, "engine listeners on it").toBe(0);
  } finally {
    authority.release();
  }
});

it.each(["memory", "simulated"] as const)(
  "a %s backend's lease signal is the caller's: the engine follows it, not on it",
  async (kind) => {
    const backend = kind === "memory" ? new MemoryBackend() : new SimBackend(new SimDisk());
    const lease = await backend.acquire({});
    try {
      expect(ownedSignal(lease.signal) === lease.signal, "an owned lease signal").toBe(false);
    } finally {
      await lease.release();
    }
  },
);

it("a handshake superseded before its welcome settles, and its client goes", async () => {
  const caller = new AbortController();
  const clients: Array<WeakRef<ProtocolClient>> = [];
  const seen = { settled: 0 };
  const cycle = async (): Promise<void> => {
    const client = new ProtocolClient(),
      first = new MessageChannel(),
      second = new MessageChannel();
    clients.push(new WeakRef(client));
    void client.connect(first.port1, caller.signal).then(
      () => seen.settled++,
      () => seen.settled++,
    );
    const next = client.reconnect(second.port1).catch(() => undefined);
    client.close();
    first.port2.close();
    second.port2.close();
    await next;
  };
  for (let i = 0; i < 24; i++) await cycle();
  for (let i = 0; i < 12; i++) {
    await turn();
    gc();
  }
  expect(seen.settled, "superseded handshakes settled").toBe(24);
  expect(getEventListeners(ownedSignal(caller.signal), "abort").length, "listeners left").toBe(0);
  expect(clients.filter((ref) => ref.deref() !== undefined).length, "clients reachable").toBe(0);
});

it("a superseded handshake's rejection, kept by the caller, keeps no closed client", async () => {
  const clients: Array<WeakRef<ProtocolClient>> = [];
  const errors: unknown[] = [];
  // One function a cycle: a loop's last iteration would keep its locals in this frame.
  const cycle = async (): Promise<void> => {
    const client = new ProtocolClient(),
      first = new MessageChannel(),
      second = new MessageChannel();
    clients.push(new WeakRef(client));
    const replaced = client.connect(first.port1).catch((error: unknown) => {
      errors.push(error);
    });
    const next = client.reconnect(second.port1).catch(() => undefined);
    client.close();
    first.port2.close();
    second.port2.close();
    await Promise.all([replaced, next]);
  };
  for (let i = 0; i < 24; i++) await cycle();
  for (let i = 0; i < 12; i++) {
    await turn();
    gc();
  }
  expect(errors, "the rejections are kept").toHaveLength(24);
  expect(clients.filter((ref) => ref.deref() !== undefined).length, "clients reachable").toBe(0);
});

it("a released I/O target keeps no reference to its former parent or a later reason", async () => {
  const cycles = Array.from({ length: 64 }, () => {
    const parent = ownedController(),
      link = ioLink(parent.signal);
    const reason = new Uint8Array(65536);
    const kept = { parent: new WeakRef(parent.signal), reason: new WeakRef(reason) };
    link.release();
    parent.abort(reason);
    return { target: link.signal, ...kept };
  });
  for (let i = 0; i < 12; i++) {
    await turn();
    gc();
  }
  expect(cycles.filter((c) => !c.target.aborted).length, "released targets stay live").toBe(64);
  expect(cycles.filter((c) => c.parent.deref() !== undefined).length, "parents kept").toBe(0);
  expect(cycles.filter((c) => c.reason.deref() !== undefined).length, "reasons kept").toBe(0);
});

it("a disconnected client lets go of its cancelled requests, open and closed", async () => {
  const client = new ProtocolClient();
  const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
  const signals: Array<WeakRef<AbortSignal>> = [];
  const cycle = async (): Promise<void> => {
    const stop = new AbortController();
    signals.push(new WeakRef(stop.signal));
    const work = db.execute("INSERT INTO t VALUES ($1)", [new Uint8Array(65536)], {
      signal: stop.signal,
    });
    stop.abort("offline");
    await expect(work).rejects.toBe("offline");
  };
  for (let i = 0; i < 64; i++) await cycle();
  const alive = async () => {
    for (let i = 0; i < 12; i++) {
      await turn();
      gc();
    }
    return signals.filter((ref) => ref.deref() !== undefined).length;
  };
  expect(await alive(), "signals kept while disconnected").toBe(0);
  client.close();
  expect(await alive(), "signals kept after close").toBe(0);
});
