/**
 * The live runtime keeps the governor's `evictableBytes`/`pinnedBytes` and the set of
 * subscriptions with unknown dependencies as running totals (live/runtime.ts `LiveTotals`). Law: they
 * equal the scan over open subscriptions they replace, at every point a caller can observe.
 */
import { expect, it } from "vitest";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { openOwner } from "../owner/native-boot.js";
import type { LiveHandle } from "../live/runtime.js";

async function until(check: () => boolean): Promise<void> {
  for (let i = 0; i < 2_000 && !check(); i++) await new Promise((r) => setTimeout(r, 1));
  expect(check()).toBe(true);
}

for (const seed of seedsFor("next-live-runtime-totals", [0x7071, 0x7072]))
  it(`running totals equal the scan through subscribe, commit, ack, eviction and close (${String(seed)})`, async () => {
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
    const audit = () => {
      const { tracked, scanned } = runtime.auditTotals();
      expect(tracked).toEqual(scanned);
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
        audit();
        if (random() < 0.5) {
          await until(() => runtime.stats.running === 0);
          audit();
        }
      }
      // Acknowledge every pending delivery so retained baselines are evictable, then apply
      // governor pressure so live-cache eviction actually runs and is audited.
      // Keep acknowledging: a subscription has one unacknowledged result at most, so one that
      // arrives after the others were acknowledged holds back the run its table's change asked for.
      await until(() => {
        for (const sub of open)
          for (const version of sub.pending.splice(0)) sub.handle.ack(version, true);
        return runtime.stats.running === 0 && runtime.stats.dirty === 0;
      });
      if (runtime.auditTotals().tracked.evictable === 0) {
        const sub = {
          handle: null as unknown as LiveHandle,
          pending: [] as number[],
          acks: true,
        };
        sub.handle = runtime.subscribe(
          "SELECT id, v FROM a",
          [],
          (result) => {
            audit();
            queueMicrotask(() => sub.handle.ack(result.version));
          },
          () => audit(),
          () => undefined,
        );
        open.push(sub);
        await until(() => runtime.auditTotals().tracked.evictable > 0);
      }
      audit();
      const evictableBefore = runtime.auditTotals().tracked.evictable;
      expect(evictableBefore).toBeGreaterThan(0);
      const usable = runtime.governor.capBytes - runtime.governor.reserveBytes;
      const pressureBytes = Math.max(
        1,
        Math.min(
          usable - 1024,
          usable - runtime.governor.usedBytes + Math.ceil(evictableBefore / 2),
        ),
      );
      const grant = await runtime.governor.admit({
        label: "live-runtime-totals-eviction",
        minimumBytes: pressureBytes,
        spillable: false,
      });
      try {
        audit();
        expect(runtime.auditTotals().tracked.evictable).toBeLessThan(evictableBefore);
      } finally {
        grant.close();
      }
      audit();
      expect(runtime.auditTotals().tracked.unknown).toBeLessThanOrEqual(open.length);
    } finally {
      for (const sub of open) sub.handle.close();
      audit();
      expect(runtime.auditTotals().tracked).toEqual({ evictable: 0, pinned: 0, unknown: 0 });
      await db.close();
    }
  });
