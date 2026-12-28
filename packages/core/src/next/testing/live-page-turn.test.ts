/**
 * What a page sees of the results of one commit.
 *
 * Law: extensions/live-queries.mdx, "Results of one commit appear together": a component that reads
 * several live queries renders once for them. A renderer collects the changes of one turn and
 * renders in a microtask after it, as React does for `useSyncExternalStore`.
 */
import { expect, it, vi } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { liveResultBytes } from "../owner/live-bytes.js";
import { LiveStore } from "../owner/live-store.js";
import type { OwnerMessage } from "../owner/protocol.js";
import { setup, until } from "./live-runtime.test-support.js";
import { fakeOwner } from "./owner-harness.js";

it.each([2, 14, 40])("%i queries that one commit changed render once", async (count) => {
  const active = await setup();
  const stores: Array<LiveStore<{ id: number; n: number }>> = [];
  const renders: number[][] = [];
  try {
    await active.client.query("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    await active.client.query("INSERT INTO t VALUES (1, 0), (2, 0)");
    const shown = () => stores.map((store) => store.getSnapshot().rows[0]?.n ?? -1);
    let scheduled = false;
    for (let at = 0; at < count; at++) {
      const store = new LiveStore<{ id: number; n: number }>(
        active.client,
        `SELECT id, n FROM t WHERE id + ${String(at)} = ${String(at + 1)}`,
        [],
        at % 2 === 0 ? {} : { key: "id" },
      );
      stores.push(store);
      store.subscribe(() => {
        if (scheduled) return;
        scheduled = true;
        queueMicrotask(() => {
          scheduled = false;
          renders.push(shown());
        });
      });
    }
    await until(() => shown().every((n) => n === 0));
    // Results share a turn if they are ready soon after the first (`LIVE_TOGETHER_MS`). A clock that
    // stands still makes that true on a machine of any speed; live-rounds.test.ts has the window.
    vi.useFakeTimers({ toFake: ["performance"] });
    for (let n = 1; n <= 3; n++) {
      renders.length = 0;
      await active.client.query("UPDATE t SET n = n + 1 WHERE id = 1");
      await until(() => shown().every((value) => value === n));
      await until(() => active.engine.live?.stats.waiting === 0);
      expect(renders).toEqual([stores.map(() => n)]);
    }
  } finally {
    vi.useRealTimers();
    for (const store of stores) await store.close();
    await active.close();
  }
});

it("each page has a turn of its own: none waits for the results of another", async () => {
  const active = await setup();
  const pages: Array<{ client: ProtocolClient; more: boolean[] }> = [];
  const ports: MessagePort[] = [];
  try {
    await active.client.query("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
    await active.client.query("INSERT INTO t VALUES (1, 0)");
    let shown = 0;
    for (let at = 0; at < 3; at++) {
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      const more: boolean[] = [];
      port2.addEventListener("message", ({ data }: MessageEvent<OwnerMessage>) => {
        if (data.t === "live") more.push(data.more ?? false);
      });
      active.server.accept(port1);
      const client = new ProtocolClient();
      await client.connect(port2);
      pages.push({ client, more });
    }
    for (let query = 0; query < 3; query++)
      for (const { client } of pages)
        client.subscribeLive(`SELECT n + ${String(query)} FROM t`, [], {
          onResult: () => void shown++,
          onError: (error) => expect.unreachable(error.message),
        });
    await until(() => shown === 9);
    await active.client.query("UPDATE t SET n = n + 1");
    await until(() => shown === 18);
    for (const { more } of pages) expect(more).toEqual([true, true, false]);
  } finally {
    for (const { client } of pages) client.close();
    for (const port of ports) port.close();
    await active.close();
  }
});

const EMPTY = liveResultBytes([], []);
/** Three live queries of a client whose owner the test plays. */
async function threeQueries() {
  const client = new ProtocolClient();
  let owner = fakeOwner();
  await client.connect(owner.port);
  const shown: string[] = [];
  const settle = () => new Promise<void>((resolve) => setImmediate(resolve));
  const handles = ["a", "b", "c"].map((name) =>
    client.subscribeLive(`SELECT 1 AS ${name}`, [], {
      onResult: (_result, version) => void shown.push(`${name}${String(version)}`),
      onError: (error) => expect.unreachable(error.message),
    }),
  );
  const seqs = () =>
    owner.sent.filter((message) => message.t === "subscribe").map((message) => message.seq);
  /** The first results of what the client subscribed on this connection. */
  const load = async (version: number) => {
    await settle();
    for (const seq of seqs())
      owner.reply({
        t: "done",
        seq,
        columns: [],
        frames: [],
        liveVersion: version,
        liveSize: EMPTY,
        summary: {
          command: "SELECT",
          rowCount: 0,
          counts: null,
          lsn: version,
          replayed: false,
          closedEarly: false,
          transaction: "idle",
          catalogVersion: 1,
        },
      });
    await settle();
  };
  await load(1);
  expect(shown.splice(0)).toEqual(["a1", "b1", "c1"]);
  return {
    client,
    shown,
    settle,
    handles,
    load,
    acknowledged: (version: number) =>
      owner.sent.filter((message) => message.t === "liveAck" && message.version === version).length,
    result: async (at: number, more: boolean) => {
      owner.reply({
        t: "live",
        seq: seqs()[at],
        version: 2,
        size: EMPTY,
        lsn: 2,
        columns: [],
        frames: [],
        ...(more ? { more } : {}),
      });
      await settle();
    },
    alive: async () => {
      owner.reply({ t: "alive" });
      await settle();
    },
    reconnect: async () => {
      owner = fakeOwner();
      await client.reconnect(owner.port);
    },
  };
}

it("the results of a turn come with its last one, and are acknowledged only then", async () => {
  const page = await threeQueries();
  await page.result(0, true);
  await page.result(1, true);
  expect(page.shown).toEqual([]);
  // The owner keeps paying for its copies until then, so what a turn keeps counts in its share.
  expect(page.acknowledged(2)).toBe(0);
  await page.result(2, false);
  expect(page.shown).toEqual(["a2", "b2", "c2"]);
  expect(page.acknowledged(2)).toBe(3);
  page.client.close();
});

it("any other message ends a turn", async () => {
  const page = await threeQueries();
  await page.result(0, true);
  await page.alive();
  expect(page.shown).toEqual(["a2"]);
  expect(page.acknowledged(2)).toBe(1);
  await page.result(1, false);
  expect(page.shown).toEqual(["a2", "b2"]);
  page.client.close();
});

it("a lost connection ends a turn: its queries load again on the next one", async () => {
  const page = await threeQueries();
  await page.result(0, true);
  await page.reconnect();
  await page.load(3);
  expect(page.shown).toEqual(["a3", "b3", "c3"]);
  page.client.close();
});

it.each([0, 1, 2])("a query closed during a turn does not hold it (query %i)", async (closed) => {
  const page = await threeQueries();
  for (let at = 0; at < 3; at++) {
    // The owner sent all three before it heard of the close.
    if (at === Math.max(1, closed)) page.handles[closed]?.close();
    await page.result(at, at < 2);
  }
  expect(page.shown).toEqual(["a2", "b2", "c2"].filter((_, at) => at !== closed));
  page.client.close();
});
