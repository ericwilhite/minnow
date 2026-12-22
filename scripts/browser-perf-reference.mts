/** Generate the public PostgreSQL analytics reference: vite-node ... <scale> <directory|--key>. */
import { mkdirSync, renameSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import {
  openPostgresReference,
  readPostgresAnswer,
  type PostgresField,
  type PostgresRow,
} from "./browser-perf/postgres-reference.mts";
import { floatBound, floatCompanion } from "./lib/browser-perf-float.mts";
import {
  compareFloatEndpoints,
  compareOrder,
  floatLimit,
  referenceSortOids,
} from "./lib/browser-perf-reference-order.mts";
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
  throw new Error("Usage: browser-perf-reference <S01|W50K|T5K> <directory [--verify]|--key>");

if (mode === "--verify") openReferenceStore(output, id).close();
else if (output === "--key") console.log(referenceKey(id));
else await generate(id, output);

interface PgPlan {
  readonly "Node Type": string;
  readonly "Sort Key"?: readonly string[];
  readonly "Group Key"?: readonly string[];
  readonly Strategy?: string;
  readonly Output: readonly string[];
  readonly Plans?: readonly PgPlan[];
}

async function postgresPlan(
  pg: Awaited<ReturnType<typeof openPostgresReference>>,
  query: string,
  sql: string,
) {
  const root = await pg.transaction(async (tx) => {
    // Expose sorts that a primary-key scan would otherwise supply implicitly. This is
    // only the untimed plan inspection; the PG answer uses the normal planner settings.
    await tx.exec("SET LOCAL enable_indexscan = off; SET LOCAL enable_indexonlyscan = off");
    const result = await tx.query<{ "QUERY PLAN": [{ Plan: PgPlan }] }>(
      `EXPLAIN (VERBOSE, FORMAT JSON) ${sql}`,
    );
    return result.rows[0]?.["QUERY PLAN"][0].Plan;
  });
  if (root === undefined) throw new Error(`${query}: missing PostgreSQL plan`);
  const hasLimit = (node: PgPlan): boolean =>
    node["Node Type"] === "Limit" || node.Plans?.some(hasLimit) === true;
  if (root.Plans?.some(hasLimit) === true)
    throw new Error(`${query}: unsupported shape: nested PostgreSQL Limit`);
  return root;
}

/** Count sort items in PostgreSQL's deparse, ignoring nested SQL and quoted text. */
function orderItemCount(definition: string): number {
  let depth = 0;
  let count = 0;
  let previous: string | undefined;
  const tokens =
    /[eE]'(?:[^'\\]|''|\\[\s\S])*'|'(?:[^']|'')*'|"(?:[^"]|"")*"|[a-zA-Z_\u0080-\uFFFF][\w$\u0080-\uFFFF]*|[()[\],;]/g;
  for (const [token] of definition.matchAll(tokens)) {
    if (token === "(" || token === "[") depth++;
    else if (token === ")" || token === "]") depth--;
    else if (depth === 0) {
      if (count === 0 && previous === "ORDER" && token === "BY") count = 1;
      else if (count > 0) {
        if (token === "LIMIT" || token === "OFFSET" || token === "FETCH" || token === ";") break;
        if (token === ",") count++;
      }
    }
    previous = token;
  }
  return count;
}

function orderContract(query: string, node: PgPlan, ordered: boolean, definition: string) {
  const count = orderItemCount(definition);
  const sortKeys =
    node["Sort Key"] ??
    (node.Strategy === "Sorted" &&
    node["Group Key"]?.every((name, i) => name === node.Plans?.[0]?.["Sort Key"]?.[i])
      ? node["Group Key"]
      : undefined);
  if (ordered !== count > 0 || (sortKeys?.length ?? 0) < count)
    throw new Error(`${query}: PostgreSQL plan could not confirm the catalogue's order contract`);
  // VERBOSE can qualify simple column references in Sort Key but omit the qualifier
  // for those same columns in Output. Never pick a column if that leaves ambiguity.
  const unqualify = (value: string) => value.replace(/\b\w+\.(?=[a-z_]\w*\b)/g, "");
  return (sortKeys ?? []).slice(0, count).map((key): ReferenceOrder => {
    const tail = /(?: (ASC|DESC))?(?: NULLS (FIRST|LAST))?$/.exec(key);
    const expression = key.slice(0, tail?.index);
    const exact = node.Output.indexOf(expression);
    const byName = node.Output.flatMap((value, c) =>
      unqualify(value) === unqualify(expression) ? [c] : [],
    );
    const column = exact >= 0 ? exact : byName.length === 1 ? byName[0] : undefined;
    if (column === undefined)
      throw new Error(
        `${query}: PostgreSQL sort key is not unambiguously projected: ${key} in ${node.Output.join(", ")}`,
      );
    const descending = tail?.[1] === "DESC";
    return {
      column,
      descending,
      nullsFirst: tail?.[2] === undefined ? descending : tail[2] === "FIRST",
    };
  });
}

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
      for (const [query, { sql, ordered }] of queries) {
        const root = await postgresPlan(pg, query, sql);
        const limit = root["Node Type"] === "Limit";
        const sortInput = limit ? root.Plans?.[0] : root;
        if (sortInput === undefined) throw new Error(`${query}: missing PostgreSQL limit input`);
        const subset = generatedReferenceLimit(sql);
        const limitTail = limit ? /\bLIMIT (\d+)(?:\s+OFFSET (\d+))?$/i.exec(sql) : null;
        if (limit && (limitTail === null || ordered === (subset !== undefined)))
          throw new Error(`${query}: unsupported PostgreSQL LIMIT contract`);
        const k = Number(limitTail?.[1]);
        const offset = Number(limitTail?.[2] ?? 0);
        const margin = 256;
        const expanded = limitTail !== null && subset === undefined && k > 0;
        const prefix = expanded && offset > 0 ? 1 : 0;
        const answerSql = expanded
          ? `${sql.slice(0, limitTail.index)}LIMIT ${k + margin + prefix} OFFSET ${offset - prefix}`
          : sql;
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
        let numericColumns: number[] = [];
        let rows = 0;
        let skipped: ReferenceRow | undefined;
        let boundary: ReferenceRow | undefined;
        let last: ReferenceRow | undefined;
        const maxRadius = new Map<number, number>();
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
          for (const { column } of order) {
            const field = schema[column];
            if (field === undefined || !referenceSortOids.has(field.oid))
              throw new Error(`${query}: unsupported PostgreSQL sort type ${field?.type ?? "?"}`);
          }
          numericColumns = schema.flatMap(({ oid }, c) =>
            oid === 700 || oid === 701 || oid === 1700 ? [c] : [],
          );
          // Stable exact keys narrow the multiset search without changing its law. A
          // primary identifier already distinguishes the wide export's 200-column rows.
          identity =
            query === "scan_export_all"
              ? [0]
              : schema.flatMap((field, c) => ([20, 21, 23, 25].includes(field.oid) ? [c] : []));
        }
        function onRows(batch: readonly PostgresRow[]) {
          for (const values of batch) {
            for (const column of numericColumns) {
              const value = values[column];
              if (value === "NaN" || value === "Infinity" || value === "-Infinity")
                throw new Error(
                  `${query}/${fields[column]?.name}: unsupported non-finite PostgreSQL value`,
                );
            }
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
              if (expanded) {
                for (const { column } of order) {
                  if (fields[column]?.oid === 701 && values[column] !== null)
                    maxRadius.set(
                      column,
                      Math.max(maxRadius.get(column) ?? 0, floatLimit(answer, column)),
                    );
                }
                if (rows === 0 && prefix === 1) {
                  if (skipped === undefined) {
                    skipped = answer;
                    continue; // Never store row o−1 as a candidate for the measured page.
                  }
                  if (compareOrder({ fields, order }, skipped.values, values) >= 0)
                    throw new Error(
                      `${query}: unsupported shape: OFFSET splits a PostgreSQL order tie`,
                    );
                }
                if (rows === k - 1) boundary = answer;
                last = answer;
              }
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
        await readPostgresAnswer(pg, sql, onFields, onRows, (definition) => {
          order = orderContract(query, sortInput, ordered, definition);
          return answerSql;
        });
        if (expanded && rows === k + margin) {
          const kth = boundary;
          if (kth === undefined || last === undefined)
            throw new Error(`${query}: missing PostgreSQL top-k boundary`);
          // The cursor stopped at the margin, not exhaustion. Prove it is beyond the cutoff
          // even at opposite ends of the admitted float intervals. An uncertain first key
          // cannot defer the decision to an exact secondary key.
          const gap = compareOrder({ fields, order }, last.values, kth.values, (x, y, column) => {
            const bestLast = -(maxRadius.get(column) ?? 0);
            const worstK = floatLimit(kth, column);
            return (
              compareFloatEndpoints(x, y, bestLast, worstK) ||
              (bestLast === 0 && worstK === 0 ? 0 : -1)
            );
          });
          if (gap <= 0)
            throw new Error(`${query}: unsupported shape: PostgreSQL top-k margin does not close`);
        }
        const answerRows = limitTail === null ? rows : Math.min(k, rows);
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
