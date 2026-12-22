/**
 * DROP TABLE under memory pressure beside waiting readers (#77 review, "DROP makes").
 *
 * A read-only transaction A is older than two drops; A's wide read and C's wide read wait in the
 * governor (a finite holder takes most of the room: what is left, with the writer's idle credit
 * it reclaims, stays below one read's minimum; since c3c89da4c a scan under tight headroom holds
 * two copies of each value, not four, so the rows are 4.5 MB: a 19.6 MB minimum, as 3 MB
 * rows needed before). The second DROP's state change, published
 * once the drop is durable, needs a few hundred bytes of metadata for its state's pin, and none
 * is free.
 *
 * Law: a refused metadata charge never escapes as an unhandled rejection, and leaves nothing half
 * done: the state without the dropped table becomes current once its pin is funded, and its
 * memory goes when the readers older than the drop close (the write path's ruling 5,
 * `write/engine.ts` `#dropTableState`). GOVERNOR-WAIT-POLICY point 5 and memory/README.md
 * "Knots": C waits only for A's transaction (a finite holder once A
 * ends) and is never refused.
 */
import { expect, it } from "vitest";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  tableInput,
} from "../write/test-support.js";
import { MiB, queuedWhile, sqlWorld } from "./sql-world.test-support.js";

const describe = (error: unknown) => {
  const e = error as { name?: string; sqlState?: string };
  return e.sqlState ?? String(e.name);
};
const within = (pending: Promise<string>, ms = 300) =>
  Promise.race([
    pending,
    new Promise<string>((resolve) => setTimeout(() => resolve("pending"), ms)),
  ]);

it("drops a table's state under metadata pressure and refuses no bystander reader", async () => {
  const w = await sqlWorld(28, 4);
  const [a, c, , other] = w.clients;
  if (a === undefined || c === undefined || other === undefined) throw new Error("clients");
  try {
    await other.query("CREATE TABLE big (id integer PRIMARY KEY, v text)");
    await other.query("CREATE TABLE small (id integer PRIMARY KEY)");
    for (let k = 1; k <= 4; k++)
      await other.query("INSERT INTO big VALUES ($1, $2)", [k, "b".repeat(4_500_000)]);
    await other.query("INSERT INTO small VALUES (1)");
    await w.h.path.quiesce();
    for (const name of ["dropped1", "dropped2"]) {
      await other.query(`CREATE TABLE ${name} (id integer PRIMARY KEY, v text)`);
      for (let k = 1; k <= 4; k++)
        await other.query(`INSERT INTO ${name} VALUES ($1, $2)`, [k, "d".repeat(1_500_000)]);
    }
    await a.query("BEGIN READ ONLY");
    await a.query("SELECT id FROM small");
    await other.query("DROP TABLE dropped1");
    const free = w.governor.capBytes - w.governor.reserveBytes - w.governor.usedBytes;
    const finite = w.governor.tryAdmit({
      label: "finite holder",
      minimumBytes: Math.max(0, free - 3 * MiB),
      spillable: false,
    });
    const aRead = a.query("SELECT id, v FROM big").then(() => "served", describe);
    expect(
      await queuedWhile(w.governor, (q) => q.session + q.admissions > 0, aRead),
      "A's read waits",
    ).toBe(true);
    const cRead = c.query("SELECT id, v FROM big").then(() => "served", describe);
    expect(
      await queuedWhile(w.governor, (q) => q.session + q.admissions > 1, cRead),
      "C's read waits",
    ).toBe(true);
    const drop2 = other.query("DROP TABLE dropped2").then(() => "served", describe);
    expect(await within(drop2, 2_000), "the DROP itself is answered").toBe("served");
    // The metadata retry publishes the state without it promptly, before A's transaction ends
    // (#77 r2 review P3: counted as a metadata writer, its grown credit is not reclaimed).
    for (let k = 0; k < 200 && w.h.path.state().tables.size > 2; k++)
      await new Promise((resolve) => setTimeout(resolve, 10));
    expect(w.h.path.state().tables.size, "the drop publishes before A ends").toBe(2);
    expect(await within(cRead), "C waits only for A's transaction: never refused").not.toBe(
      "53200",
    );
    finite?.close();
    await a.query("ROLLBACK");
    expect(await aRead).toBe("served");
    expect(await cRead).toBe("served");
    await w.h.path.quiesce();
    // The dropped tables' states are gone (big and small remain).
    for (let k = 0; k < 100 && w.h.path.state().tables.size > 2; k++)
      await new Promise((resolve) => setTimeout(resolve, 10));
    expect(w.h.path.state().tables.size, "the dropped tables' states are removed").toBe(2);
    expect(w.h.path.failure).toBeNull();
  } finally {
    await w.close();
  }
}, 120_000);

it("forgets a dropped table's pending index builds at once, though its state's pin waits", async () => {
  // #77 r2 review P3: while a drop waits for its state's pin, the table's pending index records
  // must not stay (they would hold the root's LSN back, `#rootLsn`, and stop the log's recycle).
  // The pin is refused once (`tuning.beforeDropPublish`); the records are gone at that moment.
  let refuse = false;
  let buildsAtDeferral = -1;
  const h = new Harness("strict", "memory", undefined, undefined, {
    beforeDropPublish: () => {
      if (!refuse) return false;
      refuse = false;
      buildsAtDeferral = h.path.pendingIndexBuilds;
      return true;
    },
  });
  const path = await h.open();
  try {
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", INT)]),
          })
        ).id ?? 0;
    });
    await autocommit(path, (s) => s.table(t).insert(batch(ints([1, 2, 3]), ints([4, 5, 6])), null));
    await autocommit(path, async (s) => {
      await s.changeCatalog({
        kind: "createIndex",
        index: {
          tableId: t,
          name: "t_v",
          columnIds: [path.catalog.table(t)?.columns[1]?.id ?? 0],
          unique: false,
          role: "secondary",
        },
      });
    });
    const before = path.pendingIndexBuilds;
    expect(before, "the build waits for the table's rows to flush").toBeGreaterThan(0);
    refuse = true;
    await autocommit(path, async (s) => {
      await s.changeCatalog({ kind: "dropTable", tableId: t });
    });
    expect(buildsAtDeferral, "the drop waited for its pin").toBeGreaterThanOrEqual(0);
    expect(buildsAtDeferral, "its builds were forgotten before it waited").toBe(before - 1);
    await path.quiesce();
    expect(path.state().tables.has(t), "then its state is published without it").toBe(false);
    expect(path.failure).toBeNull();
  } finally {
    await h.close();
  }
}, 60_000);
