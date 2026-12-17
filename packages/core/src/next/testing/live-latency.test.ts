import { describe, expect, it } from "vitest";
import { NativeLiveStore } from "../owner/live-store.js";
import { setup, until, publicationTurn } from "./live-runtime.test-support.js";

describe("live query scheduling latency and unkeyed suppression", () => {
  it("starts a live sweep in the microtask immediately after ChangeFeed dispatch without a second timer hop", async () => {
    const active = await setup();
    const { client } = active;
    try {
      await client.query("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)");
      await client.query("INSERT INTO t VALUES (1, 10)");

      const store = new NativeLiveStore<{ id: number; v: number }>(
        client,
        "SELECT id, v FROM t ORDER BY id",
        [],
        { key: "id", table: "t" },
      );
      const stop = store.subscribe(() => undefined);
      try {
        await store.refresh();
        expect(store.getSnapshot().rows).toEqual([{ id: 1, v: 10 }]);

        const runtime = active.engine.live;
        if (runtime === undefined) throw new Error("Missing live runtime");

        let startedBeforeTimer = false;
        const origOpen = active.engine.openSession.bind(active.engine);
        let timerFired = false;
        let sawFeed = false;
        const stopFeed = runtime.feed.observe(() => {
          sawFeed = true;
          // Schedule a macrotask timer from inside ChangeFeed delivery.
          // LiveRuntime must kick off its sweep in the microtask checkpoint BEFORE this timer fires.
          setTimeout(() => {
            timerFired = true;
          }, 0);
        });
        active.engine.openSession = (...args) => {
          if (args[0] === "live" && sawFeed && !timerFired) {
            startedBeforeTimer = true;
          }
          return origOpen(...args);
        };
        try {
          await client.query("UPDATE t SET v = 20 WHERE id = 1");
          await until(() => store.getSnapshot().rows[0]?.v === 20);
          expect(startedBeforeTimer).toBe(true);
        } finally {
          stopFeed();
          active.engine.openSession = origOpen;
        }
      } finally {
        stop();
        await store.close();
      }
    } finally {
      await active.close();
    }
    expect(active.h.governor.usedBytes).toBe(0);
  });

  it("suppresses redundant subscriber notifications on unkeyed stores when projected rows are identical", async () => {
    const active = await setup();
    const { client } = active;
    try {
      await client.query("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, hidden INTEGER)");
      await client.query("INSERT INTO items VALUES (1, 'a', 1), (2, 'b', 1)");

      const store = new NativeLiveStore<{ id: number; label: string }>(
        client,
        "SELECT id, label, hidden FROM items ORDER BY id",
        [],
        {
          decode: (result) =>
            result.rows().map((row) => ({
              id: (row as { id: number }).id,
              label: (row as { label: string }).label,
            })),
        },
      );
      let notifications = 0;
      const stop = store.subscribe(() => {
        notifications += 1;
      });
      try {
        await store.refresh();
        const initialSnap = store.getSnapshot();
        expect(initialSnap.status).toBe("ready");
        expect(initialSnap.rows).toEqual([
          { id: 1, label: "a" },
          { id: 2, label: "b" },
        ]);
        const notificationsAfterInit = notifications;

        // Updating `hidden` advances the committed version while unkeyed `decode` projects
        // identical rows: the store publishes a new snapshot with the advanced `version` (so
        // callers tracking `version` observe commit progression) while reusing the exact frozen
        // `rows` array reference (`snapshot.rows === initialSnap.rows`).
        await client.query("UPDATE items SET hidden = 2 WHERE id = 1");
        await publicationTurn();
        await until(() => {
          const stats = active.engine.live?.stats;
          return (
            active.engine.live?.seenLsn === active.engine.live?.feed.probe() &&
            stats?.dirty === 0 &&
            stats.running === 0 &&
            stats.waiting === 0
          );
        });
        expect(notifications).toBe(notificationsAfterInit + 1);
        const afterSnap = store.getSnapshot();
        expect(afterSnap.status).toBe("ready");
        if (initialSnap.status !== "ready" || afterSnap.status !== "ready") {
          throw new Error("Expected ready snapshots");
        }
        expect(afterSnap.version).not.toBe(initialSnap.version);
        expect(afterSnap.rows).toBe(initialSnap.rows);

        // Updating `label` changes projected rows and notifies once more.
        await client.query("UPDATE items SET label = 'A' WHERE id = 1");
        await until(() => store.getSnapshot().rows[0]?.label === "A");
        expect(notifications).toBe(notificationsAfterInit + 2);
      } finally {
        stop();
        await store.close();
      }
    } finally {
      await active.close();
    }
    expect(active.h.governor.usedBytes).toBe(0);
  });

  it("reuses the active server subscription across synchronous unsubscribe + resubscribe (StrictMode double-mount)", async () => {
    const active = await setup();
    const { client } = active;
    try {
      await client.query("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)");
      await client.query("INSERT INTO items VALUES (1, 'a')");

      let subscribeCalls = 0;
      const origSubscribe = client.subscribeLive.bind(client);
      client.subscribeLive = (...args) => {
        subscribeCalls += 1;
        return origSubscribe(...args);
      };
      const store = new NativeLiveStore<{ id: number; label: string }>(
        client,
        "SELECT id, label FROM items ORDER BY id",
        [],
        { key: "id", table: "items" },
      );
      let stop2: (() => void) | null = null;
      try {
        const stop1 = store.subscribe(() => undefined);
        // Simulate React StrictMode synchronous unmount -> remount inside the same turn.
        stop1();
        stop2 = store.subscribe(() => undefined);
        await until(() => store.getSnapshot().status === "ready");
        expect(subscribeCalls).toBe(1);
        expect(store.getSnapshot().rows).toEqual([{ id: 1, label: "a" }]);
      } finally {
        stop2?.();
        await store.close();
        client.subscribeLive = origSubscribe;
      }
    } finally {
      await active.close();
    }
    expect(active.h.governor.usedBytes).toBe(0);
  });
});
