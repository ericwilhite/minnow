/**
 * The live runtime keeps the governor's `pinnedBytes` and the set of subscriptions with
 * unknown dependencies as running totals (live/runtime.ts `LiveTotals`). Law: they equal the scan
 * over open subscriptions they replace, at every point a caller can observe.
 */
import { expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { openOwner } from "../owner/native-boot.js";
import type { KeyStream } from "../live/key-stream.js";
import type { LiveHandle } from "../live/runtime.js";
import { until } from "./live-runtime.test-support.js";

for (const seed of seedsFor("next-live-runtime-totals", [0x7071, 0x7072]))
  it(`running totals equal the scan through subscribe, commit, ack, close and key streams (${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const owner = await openOwner({
      backend: new MemoryBackend(),
      memoryLimitBytes: 24 << 20,
    });
    const channel = new MessageChannel();
    const protocol = new ProtocolClient();
    owner.accept(channel.port2);
    await protocol.connect(channel.port1);
    const db = new MinnowDatabaseClient(protocol, {
      ready: Promise.resolve(),
      status: () => "ready",
      close: async () => {
        await owner.close();
        channel.port1.close();
        channel.port2.close();
      },
    });
    const runtime = owner.engine.live;
    if (runtime === undefined) throw new Error("Live runtime missing");
    const base = runtime.retainedBytes;
    const audit = () => {
      const { tracked, scanned } = runtime.auditTotals();
      expect(tracked).toEqual(scanned);
    };
    const streams: KeyStream[] = [];
    const openStream = () => {
      const stream = runtime.openKeyStream(
        {
          opened: () => undefined,
          send: ({ through }) => {
            stream.acknowledge(through);
          },
          failed: () => undefined,
          dropped: () => undefined,
        },
        null,
      );
      streams.push(stream);
    };
    const open: Array<{ handle: LiveHandle; pending: number[]; acks: boolean }> = [];
    try {
      await db.execute("CREATE TABLE a (id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
      await db.execute("CREATE TABLE b (id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
      let next = 0;
      for (let step = 0; step < 60; step++) {
        const roll = random();
        if (roll < 0.3 || open.length === 0) {
          const sub = {
            handle: null as unknown as LiveHandle,
            pending: [] as number[],
            acks: random() < 0.6,
          };
          const table = random() < 0.5 ? "a" : "b";
          const sql =
            random() < 0.3 ? `SELECT count(*) AS n FROM ${table}` : `SELECT id, v FROM ${table}`;
          sub.handle = runtime.subscribe(
            sql,
            [],
            (result) => {
              audit();
              if (sub.acks) queueMicrotask(() => sub.handle.ack(result.version));
              else sub.pending.push(result.version);
            },
            () => audit(),
            () => undefined,
          );
          open.push(sub);
        } else if (roll < 0.7) {
          const table = random() < 0.5 ? "a" : "b";
          next++;
          await db.execute(`INSERT INTO ${table} VALUES ($1, $2)`, [next, "x".repeat(next % 50)]);
        } else if (roll < 0.85) {
          const sub = open[Math.floor(random() * open.length)];
          for (const version of sub?.pending.splice(0) ?? [])
            sub?.handle.ack(version, random() < 0.8);
        } else {
          const [sub] = open.splice(Math.floor(random() * open.length), 1);
          sub?.handle.close();
        }
        if (step % 7 === 3) {
          if (streams.length > 1) streams.pop()?.close();
          else openStream();
        }
        audit();
        if (random() < 0.5) {
          await until(() => runtime.stats.running === 0);
          audit();
        }
      }
      openStream();
      // Once every result is acknowledged the runtime keeps none of them, only the subscriptions.
      // Keep acknowledging: a subscription has one unacknowledged result at most, so one that
      // arrives after the others were acknowledged holds back the run its table's change asked for.
      await until(() => {
        for (const sub of open)
          for (const version of sub.pending.splice(0)) sub.handle.ack(version, true);
        return runtime.stats.running === 0 && runtime.stats.dirty === 0;
      });
      audit();
      expect(runtime.retainedBytes).toBe(base + runtime.auditTotals().tracked.pinned);
      expect(runtime.auditTotals().tracked.unknown).toBeLessThanOrEqual(open.length);
    } finally {
      for (const sub of open) sub.handle.close();
      for (const stream of streams) stream.close();
      audit();
      expect(runtime.auditTotals().tracked).toEqual({ pinned: 0, unknown: 0 });
      await db.close();
    }
  });
