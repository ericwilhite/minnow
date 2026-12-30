/**
 * A write step the memory cap refuses before it wrote anything is done in smaller ones.
 *
 * Law: next/README.md, "Bulk writes". The rows of a refused UPDATE or DELETE step are written in
 * halves, down to 256 rows; the statement keeps the size that was let in, so it does not ask for
 * the refused one again; a step of the least size that is refused fails the statement, which
 * leaves nothing behind.
 *
 * Limits: the refusals are injected at the writer's admission. Whole statements beside real memory
 * are testing/cascade-beside-cursor.test.ts's.
 */
import { expect, it, vi } from "vitest";
import { MemoryAdmissionError } from "../memory/governor.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locatedRowsOf,
  locators,
  rowsOf,
  rules,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";
import { StatementImpl } from "./transaction.js";

const ROWS = 4_096;
const HALF = ROWS / 2;

async function setup() {
  const harness = new Harness("strict", "memory");
  const path = await harness.open();
  let table = 0;
  await autocommit(path, async (statement) => {
    const { id } = await statement.changeCatalog({
      kind: "createTable",
      table: tableInput("t", [column("id", INT, false), column("v", TEXT)]),
    });
    table = id ?? 0;
  });
  for (let from = 0; from < ROWS; from += HALF)
    await autocommit(path, (statement) =>
      statement
        .table(table)
        .insert(
          batch(
            ints(Array.from({ length: HALF }, (_, k) => from + k)),
            texts(Array.from({ length: HALF }, () => "a".repeat(40))),
          ),
          null,
        ),
    );
  const located = async () => {
    const view = path.pin();
    try {
      return (await locatedRowsOf(view, table)).map(({ locator }) => locator);
    } finally {
      view.release();
    }
  };
  const values = async () => {
    const view = path.pin();
    try {
      const counts = new Map<string, number>();
      for (const row of await rowsOf(view, table)) {
        const value = String(row[1]).slice(0, 1);
        counts.set(value, (counts.get(value) ?? 0) + 1);
      }
      return Object.fromEntries(counts);
    } finally {
      view.release();
    }
  };
  return { path, table, located, values, close: () => path.close() };
}

for (const kind of ["update", "delete"] as const)
  it(`cuts a refused ${kind} step, and starts the next ones with the size that fits`, async () => {
    const { path, table, located, values, close } = await setup();
    const ids = await located();
    const write = async (statement: StatementImpl, from: number) => {
      const target = locators(ids.slice(from, from + HALF), table);
      if (kind === "delete") return statement.table(table).delete(batch(target), null);
      return statement
        .table(table, { assigned: [2] })
        .update(batch(target, texts(Array.from({ length: HALF }, () => "b".repeat(40)))), null);
    };
    /** Refuses all steps or only large ones; how many it refused for each half of the rows. */
    const run = async (refuse: "all" | "large") => {
      const tx = await path.begin();
      const statement = tx.statement({ rules });
      if (!(statement instanceof StatementImpl)) throw new Error("Not the native statement");
      const { hooks } = statement.tx;
      const admit = hooks.admit.bind(hooks);
      let asked = 0;
      let refusals = 0;
      vi.spyOn(hooks, "admit").mockImplementation((...args) => {
        // An update says how many rows its step has (the first has 256, to learn their size). A
        // delete does not: its first two steps are the large ones.
        const large = kind === "update" ? (args[3] ?? 0) > 512 : asked++ < 2;
        if (refuse === "large" && !large) return admit(...args);
        refusals++;
        return Promise.reject(new MemoryAdmissionError("the writer", args[0], 0, "is refused"));
      });
      const refused: number[] = [];
      let written = 0;
      try {
        for (const from of [0, HALF]) {
          written += await write(statement, from);
          refused.push(refusals);
          refusals = 0;
        }
        await statement.end();
        const { stepRows } = statement;
        vi.restoreAllMocks();
        await tx.commit(null);
        return { written, refused, stepRows };
      } catch (error) {
        vi.restoreAllMocks();
        statement.rollback();
        tx.rollback();
        throw error;
      }
    };
    try {
      await expect(run("all")).rejects.toMatchObject({ sqlState: "53200", overCap: false });
      expect(await values()).toEqual({ a: ROWS });
      // Two halvings find the size that fits (the other half of an update's first asks once
      // more), once and not for each step.
      expect(await run("large")).toEqual({
        written: ROWS,
        refused: [kind === "update" ? 3 : 2, 0],
        stepRows: kind === "update" ? 448 : 512,
      });
      expect(await values()).toEqual(kind === "delete" ? {} : { b: ROWS });
    } finally {
      await close();
    }
  });
