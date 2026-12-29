/**
 * Keyed live queries whose rows get other primary keys, several of them in one transaction.
 *
 * Law: extensions/live-queries.mdx. The rows are those of the newest result, whatever its columns
 * hold; with `table`, a row that got another key is told as a `rekey` from its old key to the new
 * one; the rows of an earlier snapshot never change; `patch` rebuilds the rows from those before.
 * live/README.md, "Rekey continuity": moves that are too many to be told one by one come as an
 * explicit full reset. Both also when the result itself stays: rows alike in everything but the
 * key changed places, or none of them is in the result.
 *
 * The oracle keeps the table itself, and who each row was when the transaction began.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { LiveStore } from "../owner/live-store.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

/** Column types, and SQL for the value number `$n` of each. */
const COLUMNS = {
  INTEGER: "$n",
  NUMERIC: "$n * 1.50",
  "NUMERIC[]": "ARRAY[$n, $n / 4.0]::numeric[]",
  "TEXT[]": "ARRAY['a', 'b' || $n]",
  TEXT: "'a longer text with the number ' || $n",
} as const;
type Column = keyof typeof COLUMNS;
const MOVES = [
  "two keys swapped",
  "all keys shifted",
  "keys go round",
  "new keys",
  "a key left and taken by another row",
  "many keys swapped",
] as const;
const KEYS = { INTEGER: (id: number) => id, TEXT: (id: number) => `key number ${String(id)}` };
const reach = createReach("live queries whose rows get other keys", [
  ...(Object.keys(COLUMNS) as Column[]).map((column) => `${column} column` as const),
  ...MOVES,
  "INTEGER key",
  "TEXT key",
  "values change too",
  "with the table",
  "many rows",
  "told as rekeys",
  "told as a reset",
  "rows alike changed places",
  "rows outside the result moved",
]);
afterAll(() => reach.assertReached());

interface KeyedRow {
  readonly id: string | number;
}
interface Watched {
  readonly store: LiveStore<KeyedRow>;
  /** Whether it is told of keys that moved. */
  readonly told: boolean;
  /** The rows rebuilt from patches alone. */
  replica: readonly KeyedRow[];
  readonly rekeys: Map<unknown, unknown>;
  /** Of the snapshots since the last transaction. */
  calls: number;
  resets: number;
  /** Selects no row of the table it reads. */
  readonly outside: boolean;
}

for (const seed of seedsFor("next-live-rekey", [122811, 122812, 122813, 122814, 122815, 122816]))
  it(`shows every row under its key (seed ${String(seed)})`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const int = (n: number) => Math.floor(random() * n);
    const owner = await publicOwner();
    const client = new ProtocolClient();
    const channel = new MessageChannel();
    owner.server.accept(channel.port2);
    await client.connect(channel.port1);
    const db = new MinnowDatabaseClient(client, { ready: Promise.resolve() });
    const type = random() < 0.6 ? "INTEGER" : "TEXT";
    reach.reach(`${type} key`);
    const key = KEYS[type];
    const literal = (id: number) => (type === "TEXT" ? `'${String(key(id))}'` : String(id));
    const columns = (Object.keys(COLUMNS) as Column[]).filter(() => random() < 0.5);
    if (columns.length === 0) columns.push("NUMERIC");
    for (const column of columns) reach.reach(`${column} column`);
    const values = (n: number) =>
      columns.map((column) => COLUMNS[column].replaceAll("$n", String(n)));
    // Few different values: rows that are alike in everything but the key.
    const alike = random() < 0.5;
    const value = () => (alike ? 1 : int(3));
    /** Key number by identity. */
    const table = new Map<number, number>();
    const size = random() < 0.3 ? 60 : 2 + int(9);
    if (size === 60) reach.reach("many rows");
    const stores: Watched[] = [];
    try {
      await db.execute(
        `CREATE TABLE t (id ${type} PRIMARY KEY, ${columns.map((column, at) => `c${String(at)} ${column}`).join(", ")})`,
      );
      for (let id = 1; id <= size; id++) {
        table.set(id, id);
        await db.execute(`INSERT INTO t VALUES (${[literal(id), ...values(value())].join(", ")})`);
      }
      let last = 1000;
      const sql = "SELECT * FROM t ORDER BY id";
      const none = `SELECT * FROM t WHERE id = ${literal(-1)}`;
      for (const [told, outside] of [
        [false, false],
        [true, false],
        [true, true],
      ] as const) {
        const store: LiveStore<KeyedRow> = db.liveQuery<KeyedRow>(outside ? none : sql, [], {
          key: "id",
          ...(told ? { table: "t" } : {}),
        });
        const seen: Watched = {
          ...{ store, told, outside },
          ...{ replica: [], rekeys: new Map(), calls: 0, resets: 0 },
        };
        if (told) reach.reach("with the table");
        store.subscribe(() => {
          const now = store.getSnapshot();
          if (now.status !== "ready") return;
          seen.calls++;
          seen.resets += Number(now.reset);
          const { patch, changes } = now;
          if (patch === undefined || changes === undefined)
            throw new Error("A keyed snapshot has a patch");
          if (patch.type === "reset") seen.replica = patch.rows;
          else {
            const next: KeyedRow[] = [];
            for (const [at, from] of patch.retained.entries()) {
              const kept = seen.replica[from];
              if (kept !== undefined) next[at] = kept;
            }
            for (const { index, row } of patch.changedRows) next[index] = row;
            seen.replica = next;
          }
          if (outside) for (const { from, to } of now.keyChanges ?? []) seen.rekeys.set(from, to);
          else
            for (const change of changes)
              if (change.type === "rekey") seen.rekeys.set(change.from, change.key);
        });
        stores.push(seen);
      }
      const current = async (after: string) => {
        const fresh = (await db.query(sql)).rows();
        for (const { store, outside } of stores)
          await vi.waitFor(
            () => {
              const now = store.getSnapshot();
              if (now.status === "error") throw now.error;
              expect(now, after).toMatchObject({ status: "ready", rows: outside ? [] : fresh });
            },
            { timeout: 10_000, interval: 2 },
          );
        for (const { store, replica } of stores)
          expect(replica, after).toEqual(store.getSnapshot().rows);
      };
      await current("subscribing");
      for (const move of MOVES) {
        reach.reach(move);
        const at = [...table.values()];
        const from = int(at.length),
          to = (from + 1 + int(at.length - 1)) % at.length;
        const [one = 0, other = 0] = [at[from], at[to]];
        const steps: Array<readonly [from: number, to: number]> = [];
        const free = ++last;
        switch (move) {
          case "two keys swapped":
            steps.push([one, free], [other, one], [free, other]);
            break;
          case "all keys shifted": {
            const by = Math.max(...at) + 1;
            for (const id of at) steps.push([id, id + by]);
            last += by;
            break;
          }
          case "keys go round": {
            const round = at.slice(0, 5);
            steps.push([round[0] ?? 0, free]);
            for (let i = 1; i < round.length; i++) steps.push([round[i] ?? 0, round[i - 1] ?? 0]);
            steps.push([free, round.at(-1) ?? 0]);
            break;
          }
          case "new keys":
            for (const id of at.slice(0, 3)) steps.push([id, ++last]);
            break;
          case "a key left and taken by another row":
            steps.push([one, free], [other, one]);
            break;
          case "many keys swapped":
            for (let i = 0; i + 1 < at.length && i < 30; i += 2) {
              const [a = 0, b = 0] = [at[i], at[i + 1]];
              steps.push([a, free], [b, a], [free, b]);
            }
            break;
        }
        const before = new Map(table);
        const shown = stores.map(({ store }) => store.getSnapshot().rows);
        const copies = shown.map((rows) => structuredClone(rows));
        for (const seen of stores) {
          seen.rekeys.clear();
          seen.calls = seen.resets = 0;
        }
        const changing = random() < 0.4;
        if (changing) reach.reach("values change too");
        await db.transaction(async (tx) => {
          for (const [old, next] of steps) {
            await tx.execute(`UPDATE t SET id = ${literal(next)} WHERE id = ${literal(old)}`);
            for (const [who, id] of table)
              if (id === old) {
                table.set(who, next);
                break;
              }
          }
          if (changing)
            await tx.execute(
              `UPDATE t SET c0 = ${values(value())[0] ?? ""} WHERE id = ${literal([...table.values()][from] ?? 0)}`,
            );
        });
        await current(move);
        for (const [i, rows] of shown.entries()) expect(rows, move).toEqual(copies[i]);
        const moved = [...table].flatMap(([who, id]) => {
          const old = before.get(who);
          return old === undefined || old === id ? [] : [[key(old), key(id)] as const];
        });
        const names = new Map([...moved].sort());
        // More changes than the feed names one by one come as a reset.
        for (const seen of stores.filter(({ told }) => told)) {
          await vi.waitFor(() => expect(seen.calls, `${move}: told`).toBeGreaterThan(0), {
            timeout: 10_000,
            interval: 2,
          });
          if (seen.outside) reach.reach("rows outside the result moved");
          else if (alike && !changing && move === "many keys swapped")
            reach.reach("rows alike changed places");
          if (seen.resets > 0) reach.reach("told as a reset");
          else {
            reach.reach("told as rekeys");
            // Without rows of its own a query hears of every step: from A to B, then from B to C.
            if (seen.outside) for (const [from] of names) expect(seen.rekeys.has(from)).toBe(true);
            else expect(new Map([...seen.rekeys].sort()), move).toEqual(names);
          }
        }
      }
    } finally {
      await Promise.all(stores.map(({ store }) => store.close()));
      await db.close();
      await owner.close();
    }
  });
