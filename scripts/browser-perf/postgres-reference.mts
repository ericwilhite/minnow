/** PostgreSQL input and output for the untimed analytics oracle. Never used by measured engines. */
import { PGlite } from "@electric-sql/pglite";
import { commerceEntities, generateEntityBatch } from "../../apps/site/bench/benchmark.ts";
import { STAR_TABLES, analyticsDataset } from "./catalogue.ts";
import { DATASET_COUNTS } from "./dataset-counts.ts";
import { dimensionTables, wideBatch, wideSpec } from "./page/wide-data.ts";
import { starTypes } from "./star-types.ts";

const BATCH_ROWS = 4096;
type Input = number | string | boolean | Date | null;
export type PostgresRow = ReadonlyArray<string | null>;
export interface PostgresField {
  readonly name: string;
  readonly type: string;
  readonly oid: number;
}

function csv(value: Input | undefined): string {
  if (value === undefined) throw new Error("Missing generated input value");
  if (value === null) return "";
  if (typeof value === "string") return `"${value.replaceAll('"', '""')}"`;
  if (value instanceof Date) return value.toISOString();
  return String(value);
}

async function copy(pg: PGlite, table: string, columns: ReadonlyArray<readonly Input[]>) {
  const lines = Array.from({ length: columns[0]?.length ?? 0 }, (_, row) =>
    columns.map((column) => csv(column[row])).join(","),
  );
  await pg.query(`COPY ${table} FROM '/dev/blob' WITH (FORMAT csv)`, [], {
    blob: new Blob([lines.join("\n"), "\n"]),
  });
}

export async function openPostgresReference(id: string): Promise<PGlite> {
  const counts = DATASET_COUNTS[id];
  if ((id !== "W50K" && id !== "S01") || counts === undefined)
    throw new Error(`${id}: PostgreSQL reference scale not qualified`);
  const dataset = analyticsDataset(id);

  const pg = new PGlite();
  try {
    const version = await pg.query<{ server_version_num: string }>("SHOW server_version_num");
    if (!/^18\d{4}$/.test(version.rows[0]?.server_version_num ?? ""))
      throw new Error("Analytics reference needs PostgreSQL 18");
    await pg.exec("SET TimeZone = 'UTC'; SET DateStyle = 'ISO, YMD'; SET extra_float_digits = 3");
    const locale = await pg.query<{ datcollate: string; datlocprovider: string }>(
      "SELECT datcollate, datlocprovider FROM pg_database WHERE datname = current_database()",
    );
    if (locale.rows[0]?.datcollate !== "C" || locale.rows[0]?.datlocprovider !== "c")
      throw new Error("Analytics reference needs the PostgreSQL C collation");

    if (dataset.kind === "W") {
      const spec = wideSpec(dataset.columns);
      await pg.exec(
        `CREATE TABLE events_wide (${spec.map((c) => `${c.name} ${c.minnow}`).join(", ")})`,
      );
      for (let start = 0; start < dataset.rows; start += BATCH_ROWS) {
        const count = Math.min(BATCH_ROWS, dataset.rows - start);
        const batch = wideBatch(spec, start, count, dataset.rows);
        await copy(
          pg,
          "events_wide",
          spec.map(({ name }) => {
            const column = inputColumn(batch, name);
            return name === "ts" ? column.map((ms) => new Date(Number(ms))) : column;
          }),
        );
      }
      for (const { name, rows } of dimensionTables()) {
        await pg.exec(
          `CREATE TABLE ${name} (k TEXT PRIMARY KEY, label TEXT NOT NULL, tier TEXT NOT NULL, weight DOUBLE PRECISION NOT NULL, active BOOLEAN NOT NULL)`,
        );
        await copy(pg, name, [
          rows.map((row) => row.key),
          ...(["label", "tier", "weight", "active"] as const).map((key) =>
            rows.map((row) => row[key]),
          ),
        ]);
      }
    } else {
      for (const entity of commerceEntities.filter(({ name }) => STAR_TABLES.includes(name))) {
        const types = starTypes(entity, dataset.scale);
        const columns = entity.columns.map(({ name }, i) => {
          const type = types[i]?.next;
          if (type === undefined) throw new Error(`Missing generated SQL type for ${name}`);
          return `${name} ${type}${name === entity.primaryKey ? " PRIMARY KEY" : ""}`;
        });
        await pg.exec(`CREATE TABLE ${entity.name} (${columns.join(", ")})`);
        const rows = entity.rows(dataset.scale);
        for (let start = 0; start < rows; start += BATCH_ROWS) {
          const count = Math.min(BATCH_ROWS, rows - start);
          const batch = generateEntityBatch(entity, start, count, rows, dataset.scale);
          await copy(
            pg,
            entity.name,
            entity.columns.map(({ name }) => inputColumn(batch, name)),
          );
        }
      }
    }
    for (const [table, count] of Object.entries(counts)) {
      const actual = await pg.query<{ count: string }>(
        `SELECT COUNT(*)::text AS count FROM ${table}`,
      );
      if (actual.rows[0]?.count !== String(count))
        throw new Error(`${dataset.id}/${table}: wrong PostgreSQL row count`);
    }
    await pg.exec("ANALYZE");
    return pg;
  } catch (error) {
    await pg.close();
    throw error;
  }
}

function inputColumn(batch: Record<string, Input[]>, name: string): Input[] {
  const column = batch[name];
  if (column === undefined) throw new Error(`Missing generated input column ${name}`);
  return column;
}

/** The temp view exposes PostgreSQL's field types and deparse; the cursor executes the SELECT. */
export async function readPostgresAnswer(
  pg: PGlite,
  sql: string,
  onFields: (fields: readonly PostgresField[]) => void,
  onRows: (rows: readonly PostgresRow[]) => void | Promise<void>,
  cursorSql?: (viewDefinition: string) => string,
): Promise<void> {
  await pg.transaction(async (tx) => {
    await tx.exec(`CREATE TEMP VIEW perf_answer AS ${sql}`);
    const { rows: fields } = await tx.query<PostgresField>(`
      SELECT attname AS name, format_type(atttypid, atttypmod) AS type, atttypid::integer AS oid
      FROM pg_attribute WHERE attrelid = 'pg_temp.perf_answer'::regclass AND attnum > 0
      ORDER BY attnum
    `);
    const definition =
      cursorSql === undefined
        ? undefined
        : (
            await tx.query<{ sql: string }>(
              "SELECT pg_get_viewdef('pg_temp.perf_answer'::regclass, true) AS sql",
            )
          ).rows[0]?.sql;
    if (cursorSql !== undefined && definition === undefined)
      throw new Error("Missing PostgreSQL view definition");
    const select = definition === undefined ? sql : (cursorSql?.(definition) ?? sql);
    onFields(fields);
    const parsers = Object.fromEntries(fields.map(({ oid }) => [oid, (value: string) => value]));
    await tx.exec(`DECLARE perf_rows NO SCROLL CURSOR FOR ${select}`);
    for (;;) {
      const { rows } = await tx.query<PostgresRow>(
        `FETCH FORWARD ${BATCH_ROWS} FROM perf_rows`,
        [],
        { rowMode: "array", parsers },
      );
      await onRows(rows);
      if (rows.length < BATCH_ROWS) break;
    }
    await tx.exec("DROP VIEW pg_temp.perf_answer");
  });
}
