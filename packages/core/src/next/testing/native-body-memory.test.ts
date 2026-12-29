/**
 * The query of a nested trigger's body, which runs on the native command path, waits for memory.
 *
 * Law (next/memory/README.md, "A required step", and GOVERNOR-WAIT-POLICY point 5): a write that
 * fits once a finite holder releases waits and is served; what nothing could serve is refused with
 * 53200. PostgreSQL: a statement has its effect once, or none.
 *
 * Another holder takes every free byte at the first large step of the statement.
 */
/* eslint-disable @typescript-eslint/unbound-method -- the spy calls it with its receiver */
import { afterEach, expect, it } from "vitest";
import type { Governor, Grant } from "../memory/governor.js";
import type { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { sqlWorld } from "./sql-world.test-support.js";

const LARGE = 3_000_000;
const wide = (column: string) => `repeat(left(${column}, 1), ${String(LARGE)}) || 'x'`;

let undo: () => void = () => undefined;
afterEach(() => {
  undo();
  undo = () => undefined;
});

/** Takes all that is free when a grant first asks for `atLeast` bytes; `ms` later gives it back. */
function starve(governor: Governor, atLeast: number, ms: number | null) {
  const admit = () =>
    governor.tryAdmit({ label: "another query", minimumBytes: 1, spillable: true });
  const any = admit();
  if (any === null) throw new Error("nothing is free");
  any.close();
  const prototype = Object.getPrototypeOf(any) as Pick<Grant, "tryGrow">;
  const { tryGrow } = prototype;
  const state = { taken: false, given: false };
  let holder: Grant | null = null;
  const release = () => {
    state.given = true;
    holder?.close();
    holder = null;
  };
  prototype.tryGrow = function (this: Grant, bytes: number) {
    if (!state.taken && bytes >= atLeast) {
      state.taken = true;
      holder = admit();
      if (holder !== null) {
        for (let step = governor.capBytes; step >= 1; step >>>= 1)
          while (tryGrow.call(holder, step));
        holder.allocate(holder.held);
      }
      if (ms !== null) setTimeout(release, ms);
    }
    return tryGrow.call(this, bytes);
  };
  undo = () => {
    prototype.tryGrow = tryGrow;
    release();
  };
  return state;
}

const client = (protocol: ProtocolClient) =>
  new MinnowDatabaseClient(protocol, {
    ready: Promise.resolve(),
    status: () => "ready",
    subscribeStatus: () => () => undefined,
    close: () => Promise.resolve(),
  });

async function open(body: string, capMiB = 64) {
  const world = await sqlWorld(capMiB, 2);
  const [first, second] = world.clients as [ProtocolClient, ProtocolClient];
  const db = client(first);
  for (const sql of [
    "CREATE TABLE t (id INT PRIMARY KEY, pad TEXT)",
    "CREATE TABLE log (id INT PRIMARY KEY, p TEXT)",
    "CREATE TABLE last (id INT PRIMARY KEY, p TEXT)",
    "CREATE SEQUENCE s",
    "INSERT INTO last VALUES (0, 'old'), (1, 'old')",
    "CREATE TRIGGER z AFTER INSERT ON t FOR EACH ROW BEGIN INSERT INTO log VALUES (NEW.id, NEW.pad); END",
    `CREATE TRIGGER y AFTER INSERT ON log FOR EACH ROW BEGIN ${body}; END`,
  ])
    await db.execute(sql);
  const write = () =>
    db.transaction(async (tx) => {
      // A refused first statement of a transaction is tried again, so this one is not the first.
      await tx.execute("INSERT INTO last VALUES (9, 'kept')");
      await tx.execute("INSERT INTO t VALUES (7, 'k')");
    });
  const rows = async () =>
    (await db.query("SELECT id, length(p), left(p, 1) FROM last ORDER BY id, 2")).tuples();
  return { ...world, db, reader: client(second), write, rows };
}

const OLD = [
  [0, 3, "o"],
  [1, 3, "o"],
];
const KEPT = [9, 4, "k"];
const LONG = LARGE + 1;
const cases: ReadonlyArray<readonly [string, string, unknown]> = [
  [
    "INSERT VALUES",
    `INSERT INTO last VALUES (NEW.id, ${wide("NEW.p")})`,
    [...OLD, [7, LONG, "k"], KEPT],
  ],
  [
    "UPDATE",
    `UPDATE last SET p = ${wide("NEW.p")} WHERE id < 2`,
    [[0, LONG, "k"], [1, LONG, "k"], KEPT],
  ],
];

it.each(cases)("a nested trigger's %s waits for memory", async (_, body, expected) => {
  const { governor, write, rows, close } = await open(body);
  const other = starve(governor, 100_000, 100);
  await write();
  expect(other).toEqual({ taken: true, given: true });
  undo();
  expect(await rows()).toEqual(expected);
  await close();
  expect(governor.usedBytes).toBe(0);
});

it("a nested trigger's DELETE needs none of the memory that others hold", async () => {
  const { governor, write, rows, close } = await open(
    `DELETE FROM last WHERE id < 2 AND p <> ${wide("NEW.p")}`,
  );
  const other = starve(governor, 100_000, null);
  await write();
  expect(other).toEqual({ taken: true, given: false });
  undo();
  expect(await rows()).toEqual([KEPT]);
  await close();
  expect(governor.usedBytes).toBe(0);
});

it("is refused at once, and changes nothing, where the value can never fit", async () => {
  const { governor, write, rows, close } = await open(
    `INSERT INTO last VALUES (NEW.id, repeat(left(NEW.p, 1), 30000000) || 'x')`,
  );
  await expect(write()).rejects.toMatchObject({ sqlState: "53200", overCap: true });
  expect(await rows()).toEqual(OLD);
  await close();
  expect(governor.usedBytes).toBe(0);
});

it("is refused, and changes nothing, beside a cursor nobody reads", async () => {
  const { governor, db, reader, write, rows, close } = await open(
    `INSERT INTO last VALUES (NEW.id, ${wide("NEW.p")})`,
    40,
  );
  await db.execute("CREATE TABLE big (id INT PRIMARY KEY, p TEXT)");
  for (let id = 0; id < 8; id++)
    await db.execute(`INSERT INTO big VALUES (${String(id)}, repeat('b', 1500000))`);
  const cursor = reader.cursor("SELECT id, p FROM big ORDER BY p, id", [], { frameRows: 1 });
  await cursor.next();
  await expect(write()).rejects.toMatchObject({ sqlState: "53200", overCap: false });
  expect(await rows()).toEqual(OLD);
  await cursor.close();
  await write();
  expect(await rows()).toEqual([...OLD, [7, LONG, "k"], KEPT]);
  await close();
  expect(governor.usedBytes).toBe(0);
});

it("does not run a query with a volatile function a second time", async () => {
  const { governor, write, rows, close } = await open(
    `INSERT INTO last VALUES (NEW.id, ${wide("NEW.p")} || random()::text)`,
  );
  // Held until the write ends: the refusal must not depend on how soon the body's query runs.
  const other = starve(governor, 100_000, null);
  await expect(write()).rejects.toMatchObject({ sqlState: "53200" });
  expect(other.taken).toBe(true);
  undo();
  expect(await rows()).toEqual(OLD);
  await close();
  expect(governor.usedBytes).toBe(0);
});
