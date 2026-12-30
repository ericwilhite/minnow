/**
 * One database in PostgreSQL (PGlite, UTC) and one in the 1.0 core. `compare` runs a statement in
 * both and requires the same values, NULLs, column types and SQLSTATE; PostgreSQL is the authority.
 */
import { PGlite } from "@electric-sql/pglite";
import { expect } from "vitest";
import { sqlTypeOf } from "../ir/functions.js";
import type { ParameterValue } from "../exec/executor.js";
import { PG_EPOCH_UNIX_MICROS } from "../temporal.js";
import { isInfiniteInterval } from "../temporal-text.js";
import type { PhysicalType } from "../types.js";
import { BATCH_ROWS, type Vector } from "../vector/vector.js";
import { int64At } from "../vector/int64.js";
import { isValid } from "../vector/validity.js";
import { oracleValue } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

/** PostgreSQL's type OIDs, by the engine's type name; the array type is the second number. */
const OIDS: Record<string, readonly [number, number]> = {
  bool: [16, 1000],
  bytea: [17, 1001],
  int8: [20, 1016],
  int2: [21, 1005],
  int4: [23, 1007],
  text: [25, 1009],
  json: [114, 199],
  float4: [700, 1021],
  float8: [701, 1022],
  date: [1082, 1182],
  time: [1083, 1183],
  timestamp: [1114, 1115],
  timestamptz: [1184, 1185],
  interval: [1186, 1187],
  numeric: [1700, 1231],
  uuid: [2950, 2951],
  jsonb: [3802, 3807],
};
const BPCHAR = 1042,
  VARCHAR = 1043;

function oidOf(type: PhysicalType): number {
  const name = sqlTypeOf(type.kind === "array" ? type.element : type);
  return OIDS[name ?? ""]?.[type.kind === "array" ? 1 : 0] ?? 0;
}

function clock(micros: bigint): string {
  const part = (n: bigint) => n.toString().padStart(2, "0"),
    fraction = micros % 1_000_000n,
    seconds = micros / 1_000_000n;
  return (
    `${part(seconds / 3600n)}:${part((seconds / 60n) % 60n)}:${part(seconds % 60n)}` +
    (fraction === 0n ? "" : `.${fraction.toString().padStart(6, "0").replace(/0+$/u, "")}`)
  );
}

/** One value as PostgreSQL prints it (extra_float_digits compares through Number instead). */
function cell(type: PhysicalType, vector: Vector, row: number): unknown {
  const flat =
    vector.form === "flat" ? vector : vector.form === "constant" ? vector.value : vector.dictionary;
  const slot =
    vector.form === "flat" ? row : vector.form === "constant" ? 0 : (vector.codes[row] ?? 0);
  if (
    (type.kind === "timestamp" || type.kind === "time") &&
    flat.data.layout === "int64" &&
    isValid(vector.form === "dictionary" ? vector.validity : flat.validity, slot)
  ) {
    const micros = int64At(flat.data.values, slot);
    if (type.kind === "time") return clock(micros);
    const unix = micros + PG_EPOCH_UNIX_MICROS,
      day = 86_400_000_000n,
      of = ((unix % day) + day) % day,
      date = new Date(Number((unix - of) / 1000n)).toISOString().slice(0, 10);
    return `${date} ${clock(of)}${type.zoned ? "+00" : ""}`;
  }
  if (
    flat.data.layout === "interval" &&
    isValid(
      vector.form === "dictionary" ? vector.validity : flat.validity,
      vector.form === "dictionary" ? row : slot,
    )
  ) {
    // The shared adapter refuses an infinite interval, which PostgreSQL prints.
    const { months, days, micros } = flat.data;
    if (isInfiniteInterval(months[slot] ?? 0, days[slot] ?? 0, int64At(micros, slot)))
      return (months[slot] ?? 0) > 0 ? "infinity" : "-infinity";
  }
  const value = oracleValue(vector, row);
  if (typeof value === "boolean") return value ? "t" : "f";
  if (typeof value === "bigint") return value.toString();
  if (type.kind === "float32" || type.kind === "float64") return number(value);
  if (typeof value === "number") return String(value);
  return value;
}
const number = (value: unknown): unknown =>
  value === null ? null : Object.is(Number(value), -0) ? "-0" : String(Number(value));

const plain = (value: unknown): unknown =>
  JSON.parse(JSON.stringify(value, (_, v: unknown) => (typeof v === "bigint" ? v.toString() : v)));

interface Outcome {
  readonly error?: string;
  readonly message?: string;
  readonly names?: readonly string[];
  readonly types?: readonly number[];
  readonly rows?: unknown;
}

export class PostgresPair {
  private constructor(
    readonly pg: PGlite,
    readonly core: StorageCore,
  ) {}
  /** `memtableRows` as in StorageCore: a small number stores rows in groups. */
  static async open(memtableRows?: number): Promise<PostgresPair> {
    const raw = (value: string) => value;
    const pg = new PGlite({
      parsers: Object.fromEntries(
        [...Object.values(OIDS).map(([oid]) => oid), BPCHAR, VARCHAR].map((oid) => [oid, raw]),
      ),
    });
    await pg.waitReady;
    await pg.exec("SET TIME ZONE 'UTC'");
    return new PostgresPair(pg, await new StorageCore(memtableRows).open());
  }
  async close(): Promise<void> {
    await this.core.close();
    await this.pg.close();
  }
  /** The same statement in both. */
  async run(sql: string): Promise<void> {
    await this.pg.exec(sql);
    await this.core.execute(sql);
  }
  async postgres(sql: string, params: readonly ParameterValue[] = []): Promise<Outcome> {
    try {
      const result = await this.pg.query<unknown[]>(sql, [...params], { rowMode: "array" });
      const types = result.fields.map((field) => field.dataTypeID);
      return {
        names: result.fields.map((field) => field.name),
        // User-defined types have no fixed number; both sides report them as 0.
        types: types.map((oid) => (oid === BPCHAR || oid === VARCHAR ? 25 : oid < 16384 ? oid : 0)),
        rows: plain(
          result.rows.map((row) =>
            row.map((value, at) =>
              types[at] === 700
                ? number(value === null ? null : Math.fround(Number(value)))
                : types[at] === 701
                  ? number(value)
                  : value,
            ),
          ),
        ),
      };
    } catch (error) {
      const { code, message } = error as { code?: string; message: string };
      if (code === undefined) throw error;
      return { error: code, message };
    }
  }
  async engine(sql: string, params: readonly ParameterValue[] = []): Promise<Outcome> {
    try {
      const result = await this.core.execute(sql, params);
      if (!("batches" in result)) return { types: [], rows: [] };
      const rows: unknown[][] = [];
      for (const batch of result.batches) {
        const count = batch.selection === null ? batch.length : batch.selection.count;
        for (let at = 0; at < count; at++) {
          const row = batch.selection === null ? at : (batch.selection.rows[at] ?? 0);
          rows.push(
            result.columns.map((column, index) => {
              const vector = batch.columns[index];
              if (vector === undefined) throw new Error("The batch has no such column");
              return cell(column.type, vector, row);
            }),
          );
        }
      }
      return {
        names: result.columns.map(({ name }) => name),
        types: result.columns.map(({ type }) => oidOf(type)),
        rows: plain(rows),
      };
    } catch (error) {
      const { sqlState, message } = error as { sqlState?: string; message: string };
      if (sqlState === undefined) throw error;
      return { error: sqlState, message };
    }
  }
  /** Returns PostgreSQL's SQLSTATE when both refuse the statement, else null. */
  async compare(sql: string, params: readonly ParameterValue[] = []): Promise<string | null> {
    const expected = await this.postgres(sql, params),
      actual = await this.engine(sql, params);
    if (expected.error !== undefined) {
      expect(actual.error, `${sql}: ${expected.message ?? ""} / ${actual.message ?? ""}`).toBe(
        expected.error,
      );
      return expected.error;
    }
    expect({ ...actual, names: undefined }, sql).toEqual({ ...expected, names: undefined });
    return null;
  }
  /** Moves the core's rows from the memtable into stored groups. */
  async store(): Promise<void> {
    await this.core.harness.path.recycleLog();
    await this.core.harness.path.quiesce();
  }
}

/** The last row of a table filled with this many rows is a batch of its own after a full one. */
export const FULL_THEN_ONE = BATCH_ROWS + 1;
