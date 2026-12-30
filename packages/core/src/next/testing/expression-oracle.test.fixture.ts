/**
 * One statement against PostgreSQL and two cores: the plan small values choose, and the one that
 * spools every row. The generated suites of batch expressions and aggregates share it.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, vi } from "vitest";
import { Slice } from "../exec/slices.js";
import { oracleRows } from "./differential-adapter.js";
import { spooledCore, StorageCore } from "./storage-core.js";

export type Outcome = { readonly rows: readonly unknown[] } | { readonly state: string };
export interface Run {
  readonly spool: boolean;
  /** Every deadline check yields, so work stops and resumes wherever it can. */
  readonly hurried: boolean;
}
export const PLAIN: Run = { spool: false, hurried: false };
const seldom = fc.integer({ min: 0, max: 3 }).map((x) => x === 0);
export const run: fc.Arbitrary<Run> = fc.record({ spool: seldom, hurried: seldom });

async function outcome(work: () => Promise<readonly unknown[]>): Promise<Outcome> {
  try {
    return { rows: await work() };
  } catch (error) {
    const { sqlState, code } = error as { sqlState?: string; code?: string };
    return { state: sqlState ?? code ?? String(error) };
  }
}

export class ExpressionOracle {
  readonly pg = new PGlite();
  readonly direct = new StorageCore();
  readonly spooled = spooledCore();

  async open(): Promise<this> {
    await this.pg.waitReady;
    await this.pg.query("SET timezone='UTC'");
    await this.direct.open();
    await this.spooled.open();
    return this;
  }
  async close(): Promise<void> {
    await this.direct.close();
    await this.spooled.close();
    await this.pg.close();
  }
  async both(sql: string): Promise<void> {
    await this.pg.query(sql);
    await this.direct.execute(sql);
    await this.spooled.execute(sql);
  }
  /** Moves what was written so far into segments, whose text columns may be dictionaries. */
  async flush(): Promise<void> {
    await this.direct.harness.path.flush();
    await this.spooled.harness.path.flush();
  }
  /** Compares rows, or the SQLSTATE both refuse with. */
  async compare(sql: string, { spool, hurried }: Run): Promise<Outcome> {
    const expected = await outcome(async () => (await this.pg.query(sql)).rows);
    const due = hurried ? vi.spyOn(Slice.prototype, "due").mockReturnValue(true) : undefined;
    try {
      const actual = await outcome(async () => {
        const result = await (spool ? this.spooled : this.direct).execute(sql);
        if (!("batches" in result)) throw new Error("Expected a query");
        return oracleRows(result);
      });
      expect(actual, sql).toEqual(expected);
    } finally {
      due?.mockRestore();
    }
    return expected;
  }
}

export const quote = (text: string): string => `'${text.replaceAll("'", "''")}'`;
export const pick = <T>(random: () => number, items: readonly T[]): T => {
  const item = items[Math.floor(random() * items.length)];
  if (item === undefined) throw new Error("Empty choice");
  return item;
};
