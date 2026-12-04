/** Generate the public PostgreSQL analytics reference: vite-node ... <scale> <directory|--key>. */
import { mkdirSync, renameSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { parseQuery } from "../packages/core/src/next/lower/frontend.js";
import {
  openPostgresReference,
  readPostgresAnswer,
  type PostgresField,
  type PostgresRow,
} from "./browser-perf/postgres-reference.mts";
import { floatBound, floatCompanion } from "./lib/browser-perf-float.mts";
import {
  REFERENCE_PG_VERSION,
  generatedReferenceLimit,
  openReferenceStore,
  referenceKey,
  referenceManifest,
  referenceQueries,
  referenceSchema,
  type ReferenceOrder,
  type ReferenceQuery,
  type ReferenceRow,
} from "./lib/browser-perf-reference-store.mts";

const id = process.argv[2];
const output = process.argv[3];
const mode = process.argv[4];
if (
  id === undefined ||
  output === undefined ||
  (mode !== undefined && mode !== "--verify") ||
  process.argv.length > 5
)
  throw new Error("Usage: browser-perf-reference <S01|W50K> <directory [--verify]|--key>");

if (mode === "--verify") openReferenceStore(output, id).close();
else if (output === "--key") console.log(referenceKey(id));
else await generate(id, output);

async function generate(dataset: string, directory: string) {
  const queries = referenceQueries(dataset);
  mkdirSync(directory, { recursive: true });
  const file = path.join(directory, `${dataset}.sqlite`);
  const temp = `${file}.${process.pid}.partial`;
  const pg = await openPostgresReference(dataset);
  try {
    const version = await pg.query<{ server_version_num: string }>("SHOW server_version_num");
    if (version.rows[0]?.server_version_num !== REFERENCE_PG_VERSION)
      throw new Error(
        `Expected PG ${REFERENCE_PG_VERSION}, got ${version.rows[0]?.server_version_num}`,
      );
    const db = new DatabaseSync(temp);
    try {
      db.exec(`PRAGMA temp_store = FILE; ${referenceSchema}
        CREATE TEMP TABLE float_inputs (identity TEXT PRIMARY KEY, evidence TEXT NOT NULL) WITHOUT ROWID;
        BEGIN;`);
      const insertRow = db.prepare("INSERT INTO answers VALUES (?, ?, ?, ?)");
      const insertQuery = db.prepare("INSERT INTO queries VALUES (?, ?)");
      const insertFloat = db.prepare("INSERT INTO float_inputs VALUES (?, ?)");
      const findFloat = db.prepare("SELECT evidence FROM float_inputs WHERE identity = ?");
      for (const [query, sql] of queries) {
        const plan = parseQuery(sql);
        const subset = generatedReferenceLimit(sql, plan);
        const limitTail =
          plan.orderBy.length > 0 && plan.limit !== undefined
            ? /\bLIMIT (\d+)(?:\s+OFFSET (\d+))?$/i.exec(sql)
            : null;
        if (plan.orderBy.length > 0 && plan.limit !== undefined && limitTail === null)
          throw new Error(`${query}: unsupported PostgreSQL top-k tail`);
        const companion = floatCompanion({ id: query, sql });
        db.exec("DELETE FROM float_inputs");
        let windowSum = 0;
        let windowMax = 0;
        let windowSummary: PostgresRow | undefined;
        let companionKeys: readonly PostgresField[] = [];
        if (companion !== undefined) {
          await readPostgresAnswer(
            pg,
            companion.sql,
            (fields) => {
              companionKeys = fields.slice(0, companion.keys.length);
              const reductions = fields.slice(companion.keys.length);
              if (
                companion.window === true
                  ? fields.length !== 5 ||
                    fields.some((field, c) => field.oid !== (c < 2 ? 20 : 701))
                  : reductions.length !== companion.columns.length * 3 ||
                    reductions.some((field, c) => field.oid !== (c % 3 === 0 ? 20 : 701))
              )
                throw new Error(`${query}: PostgreSQL companion has non-float8 inputs`);
            },
            (rows) => {
              for (const row of rows) {
                if (companion.window) {
                  if (row[0] === "-1") {
                    windowSummary = row;
                    continue;
                  }
                  const frame = floatBound(Number(row[1]), Number(row[2]), companion.averages[0]);
                  if (!Number.isFinite(frame)) throw new Error(`${query}: invalid frame bound`);
                  windowSum += frame;
                  windowMax = Math.max(windowMax, frame);
                } else {
                  insertFloat.run(
                    JSON.stringify(row.slice(0, companion.keys.length)),
                    JSON.stringify(row.slice(companion.keys.length)),
                  );
                }
              }
            },
          );
        }
        let fields: readonly PostgresField[] = [];
        let order: ReferenceOrder[] = [];
        let identity: number[] = [];
        let rows = 0;
        function onFields(schema: readonly PostgresField[]) {
          fields = schema;
          if (
            companion?.window !== true &&
            companionKeys.some(
              (key) =>
                !schema.some(
                  ({ name, type, oid }) =>
                    name === key.name && type === key.type && oid === key.oid,
                ),
            )
          )
            throw new Error(`${query}: PostgreSQL companion keys do not match the result schema`);
          order = plan.orderBy.map(({ expression, direction }) => {
            if (expression.kind !== "column")
              throw new Error(`${query}: unsupported order expression`);
            const name = expression.reference.split(".").at(-1);
            const column = schema.findIndex((field) => field.name === name);
            if (column < 0)
              throw new Error(`${query}: ORDER BY key is not projected: ${String(name)}`);
            return { column, descending: direction === "desc" };
          });
          // Only answers whose order does not define their match need an index. A primary
          // identifier already distinguishes the wide export without indexing its 200 fields.
          if (order.length === 0 || order.some(({ column }) => schema[column]?.oid === 701)) {
            identity =
              query === "scan_export_all"
                ? [0]
                : schema.flatMap((field, c) => ([20, 21, 23, 25].includes(field.oid) ? [c] : []));
          }
        }
        function onRows(batch: readonly PostgresRow[]) {
          for (const values of batch) {
            if (subset === undefined) {
              const float: Record<number, NonNullable<ReferenceRow["float"]>[number]> = {};
              if (companion !== undefined) {
                const key = companion.keys.map(
                  (name) => values[fields.findIndex((field) => field.name === name)],
                );
                const evidence = companion.window ? undefined : findFloat.get(JSON.stringify(key));
                const inputs =
                  evidence === undefined
                    ? undefined
                    : (JSON.parse(String(evidence.evidence)) as PostgresRow);
                for (const [c, name] of companion.columns.entries()) {
                  const column = fields.findIndex((field) => field.name === name);
                  if (fields[column]?.oid !== 701)
                    throw new Error(`${query}/${name}: not a PG float8 result`);
                  const n = Number(
                    companion.window ? (c === 0 ? windowSummary?.[1] : 1) : inputs?.[3 * c],
                  );
                  const sum = companion.window
                    ? c === 0
                      ? windowSummary?.[2]
                      : "0"
                    : inputs?.[3 * c + 1];
                  if (
                    !Number.isSafeInteger(n) ||
                    n < 0 ||
                    typeof sum !== "string" ||
                    !Number.isFinite(Number(sum)) ||
                    Number(sum) < 0
                  )
                    throw new Error(`${query}/${name}: missing or invalid PG float metadata`);
                  float[column] = [
                    n,
                    sum,
                    companion.window ? (c === 0 ? windowSum : windowMax) : 0,
                    !companion.window && companion.averages[c] === true,
                  ];
                }
              }
              const answer: ReferenceRow = {
                values,
                ...(Object.keys(float).length === 0 ? {} : { float }),
              };
              insertRow.run(
                query,
                rows,
                JSON.stringify(identity.map((c) => values[c])),
                JSON.stringify(answer),
              );
            }
            rows++;
          }
        }
        await readPostgresAnswer(pg, sql, onFields, onRows);
        const answerRows = rows;
        // Keep the exact reply to the timed SQL. Extra candidates are untimed and cannot replace
        // its first k rows. Only a float primary key can justify a different cutoff member.
        if (limitTail !== null && order[0] !== undefined && fields[order[0].column]?.oid === 701) {
          const offset = Number(limitTail[1]) + Number(limitTail[2] ?? 0);
          await readPostgresAnswer(
            pg,
            `${sql.slice(0, limitTail.index)}LIMIT 256 OFFSET ${offset}`,
            (schema) => {
              if (JSON.stringify(schema) !== JSON.stringify(fields))
                throw new Error(`${query}: PostgreSQL margin changed the answer schema`);
            },
            onRows,
          );
        }
        const metadata: ReferenceQuery = {
          fields,
          order,
          identity,
          rows: answerRows,
          storedRows: subset === undefined ? rows : 0,
          ...(subset === undefined ? {} : { subset }),
        };
        insertQuery.run(query, JSON.stringify(metadata));
        console.log(
          `${dataset}/${query}: ${metadata.rows} reference rows (${metadata.storedRows} stored)`,
        );
      }
      db.exec("COMMIT");
    } finally {
      db.close();
    }
    renameSync(temp, file);
    writeFileSync(
      path.join(directory, `${dataset}.json`),
      JSON.stringify(referenceManifest(directory, dataset)) + "\n",
    );
  } finally {
    await pg.close();
    rmSync(temp, { force: true });
  }
}
