/**
 * Who hears of a commit that leaves a live query's result as it is, and what stays the same object.
 *
 * Law: extensions/live-queries.mdx. "Your subscribers hear only of results that changed. After a
 * commit that changes nothing your query selects … `getSnapshot()` returns the same object … and no
 * subscriber is called." With `key`, "Minnow preserves object references for unchanged rows". A key
 * that moved is told through `keyChanges` too, to a query of that `table`.
 *
 * The oracle keeps the table itself: it knows which rows and which keys each commit changed. The
 * owner sends nothing for a commit that changed neither the result nor a key of a table it reads.
 */
import { afterAll, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { LiveStore, type LiveStoreOptions } from "../owner/live-store.js";
import { ProtocolClient } from "../owner/client.js";
import type { OwnerMessage } from "../owner/protocol.js";
import { publicationTurn, setup, until } from "./live-runtime.test-support.js";

const reach = createReach("live queries whose result stays", [
  "a write that changes no selected value",
  "a write to rows the query leaves out",
  "a selected value changed",
  "a key moved inside the result",
  "a key moved outside the result",
  "a row outside the result went away",
  "a key of a joined table moved",
  "a write of more rows than the feed names one by one",
]);
afterAll(() => reach.assertReached());

interface Row {
  id: number;
  n: number;
}
/** Rows with `id` below this one are in the results. */
const SHOWN = 40;

for (const seed of seedsFor("next-live-unchanged", [122701, 122702, 122703, 122704]))
  it(`calls no subscriber for a result that stays (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (from: number, to: number) => from + Math.floor(random() * (to - from + 1));
    const active = await setup();
    const client = new ProtocolClient();
    const ports: MessagePort[] = [];
    const stores: Array<LiveStore<Row>> = [];
    try {
      const { engine, server } = active;
      let sent = 0;
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      port2.addEventListener("message", ({ data }: MessageEvent<OwnerMessage>) => {
        if (data.t === "live") sent++;
      });
      server.accept(port1);
      await client.connect(port2);
      const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
      await client.query("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, hidden INTEGER)");
      await client.query("INSERT INTO t SELECT i, i, 0 FROM generate_series(1, 120) AS s(i)");
      await client.query("CREATE TABLE u (id INTEGER PRIMARY KEY)");
      await client.query("INSERT INTO u VALUES (1)");
      const table = new Map<number, number>();
      for (let id = 1; id <= 120; id++) table.set(id, id);
      const shown = () =>
        [...table]
          .filter(([id]) => id < SHOWN)
          .sort(([a], [b]) => a - b)
          .map(([id, n]): Row => ({ id, n }));
      const kinds: Array<[string, LiveStoreOptions<Row>]> = [
        ["plain", {}],
        ["keyed", { key: "id" }],
        ["keyed, told of moved keys", { key: "id", table: "t" }],
        ["joined", { key: "id", table: "t" }],
      ];
      const calls = kinds.map(() => 0);
      for (const [at, [name, options]] of kinds.entries()) {
        const store = new LiveStore<Row>(
          client,
          `SELECT t.id, t.n FROM t ${name === "joined" ? "LEFT JOIN u ON u.id = t.n" : ""}
           WHERE t.id < ${String(SHOWN)} ORDER BY t.id`,
          [],
          options,
        );
        stores.push(store);
        store.subscribe(() => (calls[at] = (calls[at] ?? 0) + 1));
      }
      const quiet = () => {
        const live = engine.live;
        if (live === undefined) return false;
        const { dirty, running, waiting } = live.stats;
        return live.seenLsn === live.feed.probe() && dirty + running + waiting === 0;
      };
      await until(() => stores.every((store) => store.getSnapshot().status === "ready"));
      await until(quiet);
      calls.fill(0);
      sent = 0;
      let next = 1000;
      for (let step = 0; step < 60; step++) {
        const before = shown();
        const objects = stores.map((store) => store.getSnapshot().rows);
        const rows = random() < 0.4 ? int(12, 100) : int(1, 4);
        const from = random() < 0.4 ? int(SHOWN, 120) : int(1, 120);
        const hit = [...table.keys()].filter((id) => id >= from && id < from + rows);
        const range = `id >= ${String(from)} AND id < ${String(from + rows)}`;
        let moved = false,
          joined = false;
        const kind = int(0, 6);
        if (kind <= 1) {
          await client.query(`UPDATE t SET hidden = hidden + 1 WHERE ${range}`);
          if (hit.length > 0) reach.reach("a write that changes no selected value");
        } else if (kind === 2) {
          await client.query(`UPDATE t SET n = n + 1 WHERE ${range}`);
          for (const id of hit) table.set(id, (table.get(id) ?? 0) + 1);
        } else if (kind === 3 && hit[0] !== undefined) {
          const [id] = hit,
            to = id < SHOWN && random() < 0.5 && !table.has(id - 1) && id > 1 ? id - 1 : next++;
          await client.query(`UPDATE t SET id = ${String(to)} WHERE id = ${String(id)}`);
          table.set(to, table.get(id) ?? 0);
          table.delete(id);
          moved = true;
          reach.reach(
            id < SHOWN ? "a key moved inside the result" : "a key moved outside the result",
          );
        } else if (kind === 4 && from >= SHOWN && hit[0] !== undefined) {
          await client.query(`DELETE FROM t WHERE id = ${String(hit[0])}`);
          table.delete(hit[0]);
          reach.reach("a row outside the result went away");
        } else if (kind === 5 && from >= SHOWN && hit[0] !== undefined) {
          await db.transaction(async (tx) => {
            await tx.execute(`DELETE FROM t WHERE id = ${String(hit[0])}`);
            await tx.execute("UPDATE u SET id = id + 1000");
          });
          table.delete(hit[0]);
          joined = true;
          reach.reach("a key of a joined table moved");
        } else {
          await client.query(`INSERT INTO t VALUES (${String(next)}, 0, 0)`);
          table.set(next++, 0);
        }
        const after = shown();
        const changed = JSON.stringify(before) !== JSON.stringify(after);
        if (hit.length > 0 && hit.every((id) => id >= SHOWN))
          reach.reach("a write to rows the query leaves out");
        if (changed) reach.reach("a selected value changed");
        if (hit.length > 10 && kind <= 2)
          reach.reach("a write of more rows than the feed names one by one");
        await publicationTurn();
        await until(quiet);
        await publicationTurn();
        for (const [at, [name]] of kinds.entries()) {
          const where = `${name}, step ${String(step)}, kind ${String(kind)}, ${range}`;
          const now = stores[at]?.getSnapshot().rows ?? [];
          expect(now, where).toEqual(after);
          // Too many rows for the feed to name reset a keyed query: its rows are new objects.
          if (name !== "plain" && hit.length <= 4) {
            const kept = new Map(objects[at]?.map((row) => [row.id, row]));
            for (const row of now)
              if (kept.get(row.id)?.n === row.n)
                expect(row === kept.get(row.id), `${where}, row ${String(row.id)}`).toBe(true);
          }
          const told = at >= 2 && moved;
          if (!changed && !told) expect(calls[at], where).toBe(0);
          else expect(calls[at], where).toBe(1);
          calls[at] = 0;
        }
        if (!changed && !moved)
          expect(sent, `messages, kind ${String(kind)}, ${range}`).toBe(joined ? 1 : 0);
        sent = 0;
      }
    } finally {
      for (const store of stores) await store.close();
      client.close();
      for (const port of ports) port.close();
      await active.close();
    }
  });
