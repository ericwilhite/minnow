/**
 * A read that lacks a little memory beside an open cursor or a live query.
 *
 * Law (docs/engine/memory.mdx): a statement that cannot fit beside an open cursor or a live query
 * is refused with 53200, `overCap` false when closing them makes room for it, and nothing waits
 * that nothing running can serve. The cursor or live query keeps working.
 *
 * The safety order is as exact as the writer's figure, and an idle writer can keep a few KB more
 * than it says: a read short by less than that seems to fit. So each case searches for the least
 * memory the read runs in, which asks for it at sizes just below that too, where the governor's
 * quiet watch alone can refuse it.
 */
import { expect, it, vi } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { orStuck } from "./still-watch.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

const MIB = 1 << 20;
const READ = "SELECT g, count(*) AS c, sum(v) AS s FROM t GROUP BY g ORDER BY c, g LIMIT 5";
const ROWS = 12_000;
/** The search ends this close to the least memory the read runs in. */
const CLOSE = 4 * 1024;

const CASES = (["cursor", "live query"] as const).flatMap((kind) =>
  (["its own", "another"] as const).map((connection) => [kind, connection] as const),
);

it.each(CASES)("is served or refused beside a %s, on %s connection", async (kind, connection) => {
  const owner = await publicOwner({ capBytes: 24 * MIB });
  const { governor, path } = owner.core.harness;
  const watch = { stuck: false };
  try {
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT NOT NULL, g INT, pad TEXT)");
    for (let from = 1; from <= ROWS; from += 2_000)
      await db.execute(
        "INSERT INTO t SELECT i, i % 101, i % 997, repeat(md5(i::text), 30) " +
          `FROM generate_series(${String(from)}, ${String(from + 1_999)}) s(i)`,
      );
    await db.compact();
    let reader = db;
    if (connection === "another") {
      const { port1, port2 } = new MessageChannel();
      owner.server.accept(port2);
      const client = new ProtocolClient();
      await client.connect(port1);
      reader = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    }

    const cursor = db.cursor("SELECT * FROM t", [], { frameRows: 100 });
    const live = db.liveQuery<{ l: number }>("SELECT length($1) AS l", ["x".repeat(2 * MIB)]);
    const frames = cursor[Symbol.asyncIterator]();
    let seen = 0;
    if (kind === "cursor") {
      const first = await frames.next();
      if (first.done !== true) seen += first.value.rows().length;
      await vi.waitFor(() => {
        expect(governor.callerHeldBytes).toBeGreaterThan(0);
      });
    } else {
      live.subscribe(() => undefined);
      await vi.waitFor(() => {
        expect(live.getSnapshot().status).toBe("ready");
      });
      expect(governor.pinnedCacheBytes).toBeGreaterThan(0);
    }
    await db.execute("UPDATE t SET v = v + 1 WHERE id <= 20");
    await path.quiesce();

    /** The read with `free` bytes free: null, or its refusal. */
    const readWith = async (free: number) => {
      const taken = governor.capBytes - governor.usedBytes + governor.evictableCacheBytes - free;
      expect(governor.canAdmitNow(taken, true)).toBe(true);
      const [rest] = await governor.admitGroup({
        label: "rest",
        grants: [{ label: "rest", minimumBytes: taken, spillable: false }],
        includesProgress: true,
      });
      if (rest === undefined) throw new Error("no grant");
      // Held for good, as the governor sees it: no work that ends.
      const end = governor.registerPermanent(() => rest.held, "rest", rest);
      try {
        await orStuck(
          governor,
          `the read with ${String(free)} bytes free`,
          reader.query(READ),
          () => {
            watch.stuck = true;
          },
        );
        return null;
      } catch (error) {
        if (watch.stuck) throw error;
        return error;
      } finally {
        end();
        rest.close();
      }
    };
    // All that does not stay for good, or for the cursor or live query. The writer gives what it can.
    const outside = governor.callerHeldBytes + governor.pinnedCacheBytes;
    const most = governor.capBytes - governor.permanentBytes - outside;
    const asked = governor
      .admitGroup({
        label: "all that can come back",
        grants: [{ label: "all", minimumBytes: most, spillable: false }],
        includesProgress: true,
      })
      .then(
        (grants) => {
          for (const grant of grants) grant.close();
          return null;
        },
        (error: unknown) => error,
      );
    const refusal = await orStuck(governor, "a request for all that can come back", asked, () => {
      watch.stuck = true;
    });
    if (refusal !== null) expect(refusal).toMatchObject({ sqlState: "53200", overCap: false });

    let little = MIB,
      enough = governor.capBytes - governor.usedBytes;
    expect(await readWith(little)).toMatchObject({ sqlState: "53200", overCap: false });
    await reader.query(READ);
    while (enough - little > CLOSE) {
      const free = Math.floor((little + enough) / 2);
      const refused = await readWith(free);
      if (refused === null) enough = free;
      else {
        expect(refused, `${String(free)} bytes free`).toMatchObject({
          sqlState: "53200",
          overCap: false,
        });
        little = free;
      }
    }

    // The cursor reads on, in its snapshot; the live query keeps its result.
    if (kind === "cursor") {
      for (let next = await frames.next(); next.done !== true; next = await frames.next())
        seen += next.value.rows().length;
      expect(seen).toBe(ROWS);
    } else expect(live.getSnapshot().rows).toEqual([{ l: 2 * MIB }]);
    await live.close();
  } finally {
    // A stuck owner cannot close; the failure is the report.
    if (watch.stuck) void owner.close().catch(() => undefined);
    else await owner.close();
  }
});
