import {
  decodeCatalogStream,
  encodeCatalogStream,
  type CatalogStreamData,
} from "../write/catalog-stream.js";
/** Cutover capability authority is the shipped index-path policy, not PostgreSQL's btree cap. */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../../engine/database.js";
import { MemoryBlockStore } from "../../storage/memory.js";
import { keyToken, secondaryTupleComponent, secondaryIndexTerm } from "../../engine/index-terms.js";
import {
  createReach,
  LONG_KEY_LIMIT_STATES,
  OVERSIZED_INVALIDATION_REPLAY_STATES,
  TRUNCATE_REPLACES_BUILD_STATES,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { normalizeSqlDomainValue } from "../../engine/sql-domains.js";
import { Catalog } from "../write/catalog.js";
import { need, UNCHARGED } from "../write/bytes.js";
import {
  batch,
  column,
  TEXT,
  INT,
  ints,
  texts,
  tableInput,
  locators,
  rules,
  Harness,
  powerLossImage,
} from "../write/test-support.js";
import { StatementImpl } from "../write/transaction.js";
import { LogCorruptionError } from "../format/log-frame.js";
import { indexLimitViolation, indexMaximumKeyBytes } from "../write/index-limits.js";
import type { TableDef } from "../access/catalog.js";
import type { PhysicalType } from "../types.js";
import {
  encodeEqualityKey,
  type KeyValue,
  KeyBatch,
  encodeKeyBatch,
} from "../keys/key-encoding.js";
import { readRows } from "../write/rows.js";
import { StorageCore } from "./storage-core.js";
import { composeEngine } from "../owner/compose.js";
import { ProtocolClient } from "../owner/client.js";
import { OwnerServer } from "../owner/server.js";
import { chunkReads } from "../exec/scan.js";
import type { FlatVector, Vector } from "../vector/vector.js";
const reach = createReach("catalog long-key limits", LONG_KEY_LIMIT_STATES);
afterAll(() => reach.assertReached());
const replayReach = createReach(
  "oversized invalidation replay",
  OVERSIZED_INVALIDATION_REPLAY_STATES,
);
afterAll(() => replayReach.assertReached());
const truncateReach = createReach(
  "build replaced by a later truncate",
  TRUNCATE_REPLACES_BUILD_STATES,
);
afterAll(() => truncateReach.assertReached());
function text(units: number, glyph: string) {
  return glyph.repeat(Math.floor(units / glyph.length)) + "x".repeat(units % glyph.length);
}
async function connection(core: StorageCore) {
  const engine = composeEngine({
    planner: core.lowerer,
    writePath: core.harness.path,
    governor: core.harness.governor,
    spill: core.spill,
    reads: chunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "long-key", epoch: 1, build: "test" }),
    ports = new MessageChannel(),
    client = new ProtocolClient();
  server.accept(ports.port1);
  await client.connect(ports.port2);
  return {
    client,
    async close() {
      client.close();
      const stop = server.quiesce("closing");
      await stop.drained;
      stop.finish();
      ports.port1.close();
      ports.port2.close();
      await engine.close();
    },
  };
}
async function locate(core: StorageCore, n: number) {
  const view = core.harness.path.pin();
  try {
    const def = need(view.catalog.tableByName("t")),
      table = view.internalTable(def.id),
      position = def.columns.findIndex((c) => c.name === "n");
    for (const segment of table.segments) {
      const deleted = await segment.deletions();
      for (let at = 0; at < segment.rowCount; at++) {
        if (deleted?.isDeleted(at)) continue;
        const locator = segment.index * 65536 + at,
          vectors = await readRows(table, [table.rowId(locator)]),
          value = need(vectors[position]).data;
        if (value.layout === "i32" && value.values[0] === n)
          return {
            tableId: def.id,
            columnId: need(def.columns.find((c) => c.name === "k")).id,
            locator,
          };
      }
    }
    throw new Error("missing mutation target");
  } finally {
    view.release();
  }
}
async function rekey(core: StorageCore, n: number, key: string) {
  const target = await locate(core, n);
  return await core.write((s) =>
    s
      .table(target.tableId, { assigned: [target.columnId] })
      .update(batch(locators([target.locator], target.tableId), texts([key])), null),
  );
}
async function remove(core: StorageCore, n: number) {
  const target = await locate(core, n);
  return await core.write((s) =>
    s.table(target.tableId).delete(batch(locators([target.locator], target.tableId)), null),
  );
}
for (const seed of seedsFor("next-catalog-key-limit-policy", [0xb512]))
  it(`matches released scalar and tuple term policies across vector forms (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom("scalar", "primaryTuple", "tuple", "legacyScalar"),
        fc.oneof(
          fc.constantFrom(0, 1, 3272, 3273, 4096, 13103, 13104, 13106, 13107, 16384, 16385),
          fc.integer({ min: 0, max: 16385 }),
        ),
        fc.constantFrom("x", "\u0800", "😀", "\0"),
        fc.constantFrom("flat", "constant", "dictionary"),
        async (shape, units, glyph, form) => {
          reach.beginHistory();
          const value = text(units, glyph);
          const created = Catalog.empty().change(
            {
              kind: "createTable",
              table: tableInput("t", [column("k", TEXT, false), column("n", INT, false)], {
                primaryKey: shape === "primaryTuple" ? [0, 1] : [0],
              }),
            },
            1,
          );
          let catalog = created.catalog;
          let index = need(catalog.table(1)?.indexes[0]);
          if (shape === "tuple" || shape === "legacyScalar") {
            catalog = catalog.change(
              {
                kind: "createIndex",
                index: {
                  tableId: 1,
                  name: "k_n",
                  columnIds: shape === "tuple" ? [1, 2] : [1],
                  unique: false,
                  role: "secondary",
                  ...(shape === "legacyScalar" ? { keyLimit: "scalar" as const } : {}),
                },
              },
              2,
            ).catalog;
            index = need(catalog.table(1)?.indexes.at(-1));
          }
          const table = need(catalog.table(1)),
            flat = texts([value]);
          let vector: Vector = flat;
          if (form === "constant")
            vector = { form: "constant", type: TEXT, value: flat, length: 1 };
          else if (form === "dictionary")
            vector = {
              form: "dictionary",
              type: TEXT,
              dictionary: flat,
              codes: Int32Array.of(0),
              validity: null,
              dictionaryId: 1,
              length: 1,
            };
          const columns = [vector, ints([1])];
          let refused = false;
          try {
            if (shape === "scalar") keyToken("string", value);
            else if (shape === "legacyScalar") secondaryIndexTerm("string", value);
            else {
              const term =
                secondaryTupleComponent("string", value) + secondaryTupleComponent("number", 1);
              if (shape === "primaryTuple") keyToken("string", term);
              else if (term.length > 65536) throw new RangeError("term limit");
            }
          } catch (error) {
            if (!(error instanceof RangeError)) throw error;
            refused = true;
          }
          const violation = indexLimitViolation(index, table, columns, null, 0, 1);
          expect(violation !== null).toBe(refused);
          if (violation !== null) {
            expect(violation).toBeInstanceOf(RangeError);
            expect(violation.code).toBe("MINNOW_INDEX_KEY_TOO_LONG");
            reach.reach("typed semantic refusal");
          } else {
            const keys = new KeyBatch(UNCHARGED);
            try {
              if (
                !encodeKeyBatch(
                  "equality",
                  index.columnIds.map((id) => ({
                    vector: need(columns[table.columns.findIndex((c) => c.id === id)]),
                    direction: "asc",
                    nulls: "first",
                  })),
                  { length: 1, selection: null },
                  keys,
                ).done
              )
                throw new Error("A key batch was not encoded whole");
              expect(keys.key(0).length).toBeLessThanOrEqual(indexMaximumKeyBytes(index, table));
            } finally {
              keys.close();
            }
          }
          reach.reach(
            shape === "legacyScalar"
              ? "legacy scalar secondary"
              : shape === "primaryTuple"
                ? "composite primary budget"
                : shape === "tuple"
                  ? "secondary tuple budget"
                  : "scalar primary budget",
          );
          reach.reach(form);
          reach.reach(
            glyph === "😀" ? "UTF16 astral" : glyph === "\0" ? "embedded NUL" : "other Unicode",
          );
          if (glyph === "\u0800" && units <= 16384 && units > 13107)
            reach.reach("UTF8 width is not units");
        },
      ),
      { seed, numRuns: 96 },
    );
  }, 120_000);

for (const seed of seedsFor("next-catalog-long-key-sql", [0xb513]))
  it(`keeps ordinary point reads and real SQL invalid-index scans exact (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom("primary", "unique", "secondary"),
        fc.constantFrom(4096, 13106, 13107, 16384, 16385),
        fc.constantFrom("x", "\u0800", "😀"),
        async (shape, units, glyph) => {
          reach.beginHistory();
          const core = await new StorageCore(4).open();
          let active = await connection(core);
          const store = new MemoryBlockStore(),
            released = new MinnowDatabase(store);
          const value = text(units, glyph);
          try {
            const ddl =
              shape === "primary"
                ? "CREATE TABLE t(k TEXT PRIMARY KEY,n INTEGER)"
                : "CREATE TABLE t(k TEXT,n INTEGER PRIMARY KEY)";
            await active.client.query(ddl);
            await released.execute(ddl);
            if (shape !== "primary") {
              const index = `CREATE ${shape === "unique" ? "UNIQUE " : ""}INDEX by_k ON t(k)`;
              await active.client.query(index);
              await released.execute(index);
            }
            await core.writeBatch("insertBatch", "t", [{ k: "a", n: 1 }]);
            await released.execute("INSERT INTO t VALUES('a',1)");
            const prepared = await active.client.prepare(
              "SELECT n FROM t WHERE k >= $1 AND k <= $1",
            );

            const old = core.harness.path.pin();
            try {
              let authorityError = false;
              try {
                await released.execute("INSERT INTO t VALUES($1,2)", [value]);
              } catch (error) {
                if (!(error instanceof RangeError)) throw error;
                authorityError = true;
              }
              if (authorityError) {
                await expect(
                  core.writeBatch("insertBatch", "t", [{ k: value, n: 2 }]),
                ).rejects.toMatchObject({ code: "MINNOW_INDEX_KEY_TOO_LONG" });
                expect((await active.client.query("SELECT n FROM t ORDER BY n")).rows()).toEqual([
                  [1],
                ]);
                reach.reach("write refusal atomic");
              } else {
                await core.writeBatch("insertBatch", "t", [{ k: value, n: 2 }]);
                expect(
                  (
                    await active.client.query(
                      "SELECT n FROM t WHERE CASE WHEN k=$1 THEN true ELSE false END",
                      [value],
                    )
                  ).rows(),
                ).toEqual([[2]]);
                const def = need(core.harness.path.catalog.tableByName("t")),
                  index = need(
                    def.indexes.find((i) =>
                      shape === "primary" ? i.role === "primary" : i.name === "by_k",
                    ),
                  );
                const legacyIndex = (await released.introspect()).tables[0]?.indexes?.find(
                  (i) => i.name === "by_k",
                );
                expect(index.invalid === true).toBe(legacyIndex?.state === "invalid");
                if (index.invalid === true) {
                  const unavailable = core.harness.path.pin();
                  try {
                    expect(() => unavailable.index(def.id, index.id)).toThrow();
                  } finally {
                    unavailable.release();
                  }
                  const replanned = core.lowerer.lower(
                    "SELECT n FROM t WHERE k=$1",
                    core.context(),
                  );
                  if (replanned.kind !== "query") throw new Error("query expected");
                  expect(JSON.stringify(replanned.plan.root)).not.toMatch(
                    /"op":"(?:keyLookup|indexRange)"/,
                  );
                  expect((await active.client.execute(prepared.id, [value])).rows()).toEqual([[2]]);
                  reach.reach("invalid secondary scans");
                  reach.reach("prepared replan");
                }
                if (index.invalid !== true) {
                  const pinned = core.harness.path.pin(),
                    keys = new KeyBatch(UNCHARGED);
                  try {
                    if (
                      !encodeKeyBatch(
                        "equality",
                        [{ vector: texts([value]), direction: "asc", nulls: "first" }],
                        { length: 1, selection: null },
                        keys,
                      ).done
                    )
                      throw new Error("A key batch was not encoded whole");
                    const found: number[] = [];
                    await pinned.index(def.id, index.id).resolve(keys.key(0), found);
                    expect(found).toHaveLength(1);
                    const row = await readRows(pinned.internalTable(def.id), found);
                    const n = need(row[def.columns.findIndex((c) => c.name === "n")]).data;
                    expect(n.layout === "i32" ? n.values[0] : null).toBe(2);
                  } finally {
                    keys.close();
                    pinned.release();
                  }
                }
                const changed = text(units - 1, glyph) + "z";
                await rekey(core, 2, changed);
                expect(
                  (
                    await active.client.query(
                      "SELECT n FROM t WHERE CASE WHEN k=$1 THEN true ELSE false END",
                      [changed],
                    )
                  ).rows(),
                ).toEqual([[2]]);
                await remove(core, 2);
                expect((await active.client.query("SELECT n FROM t ORDER BY n")).rows()).toEqual([
                  [1],
                ]);
                reach.reach("update and delete");
              }
              const def = need(old.catalog.tableByName("t")),
                key = need(
                  def.indexes.find((i) =>
                    shape === "primary" ? i.role === "primary" : i.name === "by_k",
                  ),
                );
              const keys = new KeyBatch(UNCHARGED);
              try {
                if (
                  !encodeKeyBatch(
                    "equality",
                    [{ vector: texts(["a"]), direction: "asc", nulls: "first" }],
                    { length: 1, selection: null },
                    keys,
                  ).done
                )
                  throw new Error("A key batch was not encoded whole");
                const found: number[] = [];
                await old.index(def.id, key.id).resolve(keys.key(0), found);
                expect(found).toHaveLength(1);
              } finally {
                keys.close();
              }
              reach.reach("old ready snapshot");
            } finally {
              old.release();
            }
            const policy = core.harness.path.catalog
              .tableByName("t")
              ?.indexes.map((i) => [i.id, i.invalid]);
            await active.close();
            await core.harness.reopen();
            active = await connection(core);
            expect(
              (
                await active.client.query(
                  "SELECT n FROM t WHERE CASE WHEN k='a' THEN true ELSE false END",
                )
              ).rows(),
            ).toEqual([[1]]);
            expect(
              core.harness.path.catalog.tableByName("t")?.indexes.map((i) => [i.id, i.invalid]),
            ).toEqual(policy);
            reach.reach("durable catalog policy");
          } finally {
            await active.close();
            await core.close();
            await released.close();
            store.close();
          }
          expect(core.harness.governor.usedBytes).toBe(0);
        },
      ),
      { seed, numRuns: 24 },
    );
  }, 180_000);

for (const seed of seedsFor("next-catalog-limit-rollback-backfill", [0xb514]))
  it(`undoes invalidation and backfills without planner-ready omissions (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(fc.constantFrom(13107, 16384), fc.boolean(), async (units, rollback) => {
        reach.beginHistory();
        const core = await new StorageCore(4).open();
        let active = await connection(core);
        const c = active.client,
          value = text(units, "\u0800");
        try {
          await c.query("CREATE TABLE t(id INTEGER PRIMARY KEY,k TEXT)");
          await c.query("CREATE INDEX by_k ON t(k)");
          await core.writeBatch("insertBatch", "t", [{ id: 1, k: "a" }]);
          const tx = await core.harness.path.begin(),
            savepoint = tx.savepoint(),
            s = tx.statement({ rules }),
            tid = need(tx.catalog.tableByName("t")).id;
          try {
            await s.table(tid).insert(batch(ints([2]), texts([value])), null);
            await s.end();
            expect(
              tx.catalog.tableByName("t")?.indexes.find((i) => i.name === "by_k")?.invalid,
            ).toBe(true);
            if (rollback) {
              tx.rollback();
              reach.reach("transaction undo");
            } else {
              tx.rollbackTo(savepoint);
              const receipt = await tx.commit(null);
              await receipt.durable;
              reach.reach("savepoint undo");
            }
          } catch (error) {
            s.rollback();
            tx.rollback();
            throw error;
          }
          const def = need(core.harness.path.catalog.tableByName("t"));
          expect(def.indexes.find((i) => i.name === "by_k")?.invalid).toBeUndefined();
          await c.query("DROP INDEX by_k");
          await core.writeBatch("insertBatch", "t", [{ id: 2, k: value }]);
          await c.query("CREATE INDEX by_k ON t(k)");
          expect(
            core.harness.path.catalog.tableByName("t")?.indexes.find((i) => i.name === "by_k")
              ?.invalid,
          ).toBe(true);
          expect((await c.query("SELECT id FROM t WHERE k=$1", [value])).rows()).toEqual([[2]]);
          reach.reach("backfill invalidation");
          await c.query("DROP INDEX by_k");
          await expect(c.query("CREATE UNIQUE INDEX unique_k ON t(k)")).rejects.toMatchObject({
            code: "MINNOW_INDEX_KEY_TOO_LONG",
          });
          expect(
            core.harness.path.catalog.tableByName("t")?.indexes.some((i) => i.name === "unique_k"),
          ).toBe(false);
          await c.query("CREATE INDEX by_k ON t(k)");
          await active.close();
          await core.harness.reopen();
          active = await connection(core);
          expect(
            (await active.client.query("SELECT id FROM t WHERE k=$1", [value])).rows(),
          ).toEqual([[2]]);
          reach.reach("backfill replay");
        } finally {
          await active.close();
          await core.close();
        }
        expect(core.harness.governor.usedBytes).toBe(0);
      }),
      { seed, numRuns: 8 },
    );
  }, 180_000);

for (const seed of seedsFor("next-catalog-domain-term-costs", [0xb517]))
  it(`counts canonical legacy domain components at tuple boundaries (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.constantFrom("numeric", "uuid", "date", "time", "interval", "enum"),
        fc.integer({ min: -1, max: 1 }),
        fc.boolean(),
        (family, extra, primary) => {
          reach.beginHistory();
          let vector: FlatVector, legacy: string;
          switch (family) {
            case "numeric": {
              const coefficient = 123456789012345678901234567890n;
              vector = {
                form: "flat",
                type: { kind: "decimal", precision: null, scale: null },
                length: 1,
                validity: null,
                data: {
                  layout: "decimal",
                  scale: 6,
                  scales: null,
                  specials: null,
                  coefficients: { repr: "wide", values: [coefficient] },
                },
              };
              legacy = need(
                normalizeSqlDomainValue({ kind: "numeric" }, "123456789012345678901234.567890"),
              );
              break;
            }
            case "uuid":
              vector = {
                form: "flat",
                type: { kind: "uuid" },
                length: 1,
                validity: null,
                data: { layout: "fixed16", bytes: new Uint8Array(16).fill(17) },
              };
              legacy = need(
                normalizeSqlDomainValue({ kind: "uuid" }, "11111111-1111-1111-1111-111111111111"),
              );
              break;
            case "date":
              vector = ints([0], { kind: "date" });
              legacy = need(normalizeSqlDomainValue({ kind: "date" }, "2000-01-01"));
              break;
            case "time":
              vector = {
                form: "flat",
                type: { kind: "time" },
                length: 1,
                validity: null,
                data: {
                  layout: "int64",
                  values: { repr: "int64", values: BigInt64Array.of(1234567890n) },
                },
              };
              legacy = need(normalizeSqlDomainValue({ kind: "time" }, "00:20:34.56789"));
              break;
            case "interval":
              vector = {
                form: "flat",
                type: { kind: "interval" },
                length: 1,
                validity: null,
                data: {
                  layout: "interval",
                  months: Int32Array.of(2),
                  days: Int32Array.of(-3),
                  micros: { repr: "int64", values: BigInt64Array.of(4500n) },
                },
              };
              legacy = need(
                normalizeSqlDomainValue({ kind: "interval" }, "2 months -3 days 4500 microseconds"),
              );
              break;
            default: {
              const name = 'm"\\\n',
                label = '😀"\\\n水',
                type = { kind: "enum" as const, name, labels: ["other", label] };
              vector = { ...texts([label]), type };
              legacy = need(
                normalizeSqlDomainValue({ kind: "enum", name, values: type.labels }, label),
              );
              break;
            }
          }
          const budget = primary ? 16384 : 65536,
            term = secondaryTupleComponent("string", legacy);
          const units = Math.floor((budget - term.length - 5) / 5) + extra,
            value = "\u0800".repeat(units);
          let catalog = Catalog.empty().change(
            {
              kind: "createTable",
              table: tableInput(
                "domain",
                [column("k", TEXT, false), column("v", vector.type, false)],
                { primaryKey: primary ? [0, 1] : null },
              ),
            },
            1,
          ).catalog;
          if (!primary)
            catalog = catalog.change(
              {
                kind: "createIndex",
                index: {
                  tableId: 1,
                  name: "term",
                  columnIds: [1, 2],
                  unique: true,
                  role: "secondary",
                },
              },
              2,
            ).catalog;
          const table = need(catalog.table(1)),
            index = need(table.indexes[0]);
          let refused = false;
          try {
            const full = secondaryTupleComponent("string", value) + term;
            if (primary) keyToken("string", full);
            else if (full.length > 65536) throw new RangeError("whole term");
          } catch (error) {
            if (!(error instanceof RangeError)) throw error;
            refused = true;
          }
          expect(
            indexLimitViolation(index, table, [texts([value]), vector], null, 0, 1) !== null,
          ).toBe(refused);
          reach.reach("canonical domain term costs");
          reach.reach(family === "enum" ? "enum without native cache" : "other domain components");
        },
      ),
      { seed, numRuns: 48 },
    );
  });

for (const seed of seedsFor("next-index-policy-corruption", [0xb519]))
  it(`refuses malformed catalog policy and availability metadata (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.constantFrom("unknown", "uniqueInvalid", "falseFlag", "scalarTuple"),
        (mode) => {
          reach.beginHistory();
          const catalog = Catalog.empty().change(
            {
              kind: "createTable",
              table: tableInput("t", [column("k", TEXT, false), column("n", INT, false)]),
            },
            1,
          ).catalog;
          const data = decodeCatalogStream(catalog.encode()) as unknown as {
            tables: Array<{ indexes: Array<Record<string, unknown>> }>;
          };
          const index = need(data.tables[0]?.indexes[0]);
          if (mode === "unknown") index.keyLimit = "future";
          else if (mode === "uniqueInvalid") index.invalid = true;
          else if (mode === "falseFlag") index.invalid = false;
          else {
            index.keyLimit = "scalar";
            index.columnIds = [1, 2];
          }
          expect(() =>
            Catalog.decode(encodeCatalogStream(data as unknown as CatalogStreamData)),
          ).toThrow(expect.objectContaining({ code: "MINNOW_STORE_CORRUPT" }));
          reach.reach("catalog policy corruption refusal");
        },
      ),
      { seed, numRuns: 16 },
    );
  });

for (const seed of seedsFor("next-fixed-index-capacity", [0xb51d]))
  it(`bounds every fixed scalar's actual equality encoding (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.constantFrom(
          "bool",
          "int32",
          "float32",
          "float64",
          "int64",
          "date",
          "time",
          "timestamp",
          "uuid",
          "interval",
        ),
        fc.integer({ min: -100, max: 100 }),
        (kind, n) => {
          reach.beginHistory();
          let type: PhysicalType,
            value: KeyValue = n;
          switch (kind) {
            case "bool":
              type = { kind: "bool" };
              value = n > 0;
              break;
            case "int32":
              type = INT;
              break;
            case "float32":
              type = { kind: "float32" };
              value = n / 4;
              break;
            case "float64":
              type = { kind: "float64" };
              value = n / 4;
              break;
            case "int64":
              type = { kind: "int64" };
              value = BigInt(n);
              break;
            case "date":
              type = { kind: "date" };
              break;
            case "time":
              type = { kind: "time" };
              value = BigInt(Math.abs(n));
              break;
            case "timestamp":
              type = { kind: "timestamp", zoned: false };
              value = BigInt(n);
              break;
            case "uuid":
              type = { kind: "uuid" };
              value = new Uint8Array(16).fill(n & 255);
              break;
            default:
              type = { kind: "interval" };
              value = { months: n, days: 0, micros: 0n };
          }
          const catalog = Catalog.empty().change(
            { kind: "createTable", table: tableInput("fixed", [column("k", type, false)]) },
            1,
          ).catalog;
          const table = need(catalog.table(1)),
            index = need(table.indexes[0]);
          const key = encodeEqualityKey([{ type, value }]);
          expect(indexMaximumKeyBytes(index, table)).toBeGreaterThanOrEqual(key.length);
          reach.reach(
            kind === "float32" ? "float32 full equality width" : "other fixed equality widths",
          );
        },
      ),
      { seed, numRuns: 48 },
    );
  });

/** A storage core over the simulated disk, so a recovery can open a copy of its files. */
async function simCore(disk?: Harness["disk"]) {
  const core = new StorageCore();
  Object.defineProperty(core, "harness", { value: new Harness("strict", "sim", undefined, disk) });
  return await core.open();
}

type Fault =
  | "none"
  | "first invalidation missing"
  | "every invalidation missing"
  | "ALTER drops the invalid flag"
  | "retired id reused"
  | "ALTER of another table lists a live id"
  | "CREATE TABLE lists a live id"
  | "CREATE TABLE lists a dropped id"
  | "ALTER adds an index it did not build"
  | "CREATE TABLE lists one id twice"
  | "ALTER lists one id twice"
  | "ALTER leaves out an index";
/**
 * Faults that log an index under an id another index holds or held, or one no build made: refused
 * whatever the key.
 */
const REUSE: readonly Fault[] = [
  "retired id reused",
  "ALTER of another table lists a live id",
  "CREATE TABLE lists a live id",
  "CREATE TABLE lists a dropped id",
  "ALTER adds an index it did not build",
  "CREATE TABLE lists one id twice",
  "ALTER lists one id twice",
  "ALTER leaves out an index",
];
const REFUSAL: Record<Fault, string> = {
  none: "",
  "first invalidation missing": "Oversized nonunique key lacks logged invalidation",
  "every invalidation missing": "Oversized nonunique key lacks logged invalidation",
  "ALTER drops the invalid flag": "A logged ALTER presents an invalid index as valid",
  "retired id reused": "A logged index reuses a retired index id",
  "ALTER of another table lists a live id": "A logged index reuses a retired index id",
  "CREATE TABLE lists a live id": "A logged index reuses a retired index id",
  "CREATE TABLE lists a dropped id": "A logged index reuses a retired index id",
  "ALTER adds an index it did not build": "A logged ALTER adds an index it did not build",
  "CREATE TABLE lists one id twice": "A logged index reuses a retired index id",
  "ALTER lists one id twice": "A logged index reuses a retired index id",
  "ALTER leaves out an index": "A logged ALTER leaves out an index it did not drop",
};

/**
 * Law: an acknowledged commit survives a reopen and a power loss (PostgreSQL: COMMIT is durable),
 * and the log is its only record. A commit may meet an oversized nonunique key, invalidate the
 * index (logged), then drop the index or its table, or build another; replay must accept that
 * history from each index's own logged invalidation, whatever the final catalog holds. It must
 * refuse a body from a faulty writer: an oversized key without the invalidation of the index
 * that met it (the first of two, or all), a later definition that presents an invalid index as
 * valid (an invalid index serves no reads, next/access/catalog.ts `IndexDef.invalid`), or an
 * index id reused after it was retired, or listed by another table's definition while its index
 * lives (catalog.ts: ids are never reused, and a table's definition names its own indexes or
 * fresh ones, each once), or a fresh index in an ALTER that no logged build made, or an ALTER
 * that leaves out an index no logged dropIndex removed (an ALTER logs each index it adds as a
 * createIndex first, and each it removes as a dropIndex, `#planAlterTable`). The writer faults are made where the writer
 * decides, never by editing a frame.
 */
for (const seed of seedsFor("next-oversized-invalidation-replay", [0xb51e, 0xb51f]))
  it(`replays each index's invalidation from the log (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom("backfill" as const, "insert" as const),
        fc.constantFrom("none" as const, "other" as const, "reuse name" as const),
        fc.constantFrom("drop index" as const, "drop table" as const, "keep" as const),
        fc.boolean(),
        // Half the histories are legal, so each legal reach state is met on every seed.
        fc.oneof(
          { arbitrary: fc.constant<Fault>("none"), weight: 1 },
          {
            arbitrary: fc.constantFrom<Fault>(
              "first invalidation missing",
              "every invalidation missing",
              "ALTER drops the invalid flag",
              "retired id reused",
              "ALTER of another table lists a live id",
              "CREATE TABLE lists a live id",
              "CREATE TABLE lists a dropped id",
              "ALTER adds an index it did not build",
              "CREATE TABLE lists one id twice",
              "ALTER lists one id twice",
              "ALTER leaves out an index",
            ),
            weight: 1,
          },
        ),
        fc.constantFrom(12, 13107, 16384),
        fc.constantFrom("x", "\u0800"),
        fc.constantFrom("WAL reopen" as const, "power-loss image" as const),
        async (route, drawnSecond, retire, drawnAlter, fault, units, glyph, recovery) => {
          replayReach.beginHistory();
          // A reused id needs a retired one; the ALTER fault needs an ALTER.
          const second = fault === "retired id reused" ? "reuse name" : drawnSecond,
            alter = drawnAlter || fault === "ALTER drops the invalid flag",
            value = text(units, glyph),
            oversized = units > 12;
          // Independent of the engine: every index here meets the row, so each is invalid iff
          // the key is oversized; the reused name is a new index.
          const expectedIndexes = [
            ...(second === "reuse name" ? [] : ["iw"]),
            ...(second === "other" ? ["other"] : []),
            ...(second === "reuse name" ? ["iw"] : []),
          ]
            .filter((name) => !(retire === "drop index" && name === "iw"))
            .map((name) => [name, oversized]);
          // Missing records matter only for an oversized key; the others refuse whatever the key.
          const refusal =
            REUSE.includes(fault) || (oversized && fault !== "none") ? REFUSAL[fault] : null;
          // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver.
          const original = Catalog.prototype.change;
          /** The logged definition of `table` (never the live one) lists `id` as a valid index. */
          const ghost = (
            op: "alterTable" | "createTable",
            table: string,
            id: number | ((logged: TableDef) => number),
          ) =>
            vi.spyOn(Catalog.prototype, "change").mockImplementation(function (
              this: Catalog,
              change,
              version,
            ) {
              const result = original.call(this, change, version);
              return {
                ...result,
                logged: result.logged.map((entry) =>
                  entry.op !== op || entry.table.name !== table
                    ? entry
                    : {
                        ...entry,
                        table: {
                          ...entry.table,
                          indexes: [
                            ...entry.table.indexes,
                            {
                              id: typeof id === "number" ? id : id(entry.table),
                              name: "ghost",
                              tableId: entry.table.id,
                              columnIds: [need(entry.table.columns[0]).id],
                              unique: false,
                              kind: "ordered" as const,
                              role: "secondary" as const,
                            },
                          ],
                        },
                      },
                ),
              };
            });
          const missing = () =>
            vi
              .spyOn(StatementImpl.prototype, "invalidateIndexes")
              .mockImplementation(() => undefined);
          const core = await simCore();
          let active = await connection(core),
            image: Harness["disk"] | null = null,
            firstId = 0;
          const indexes = (of: StorageCore) =>
            of.harness.path.catalog
              .tableByName("t")
              ?.indexes.filter((index) => index.role === "secondary")
              .map((index) => [index.name, index.invalid === true, index.id] as const);
          try {
            const c = active.client;
            await c.query("CREATE TABLE t(id INTEGER PRIMARY KEY,k TEXT)");
            await c.query("CREATE TABLE u(id INTEGER PRIMARY KEY)");
            await c.query("INSERT INTO u VALUES (7)");
            // Another table's index, dropped: its id is retired.
            let droppedId = 0;
            if (fault === "CREATE TABLE lists a dropped id") {
              await c.query("CREATE INDEX gone ON u(id)");
              droppedId = need(
                core.harness.path.catalog.tableByName("u")?.indexes.find((i) => i.name === "gone"),
              ).id;
              await c.query("DROP INDEX gone");
            }
            // Another table's own valid index, which a faulty ALTER of that table leaves out.
            if (fault === "ALTER leaves out an index") await c.query("CREATE INDEX ui ON u(id)");
            if (route === "backfill") await c.query("INSERT INTO t VALUES (1,$1)", [value]);
            else await c.query("CREATE INDEX iw ON t(k)");
            // The first index's id: allocated next by the build, or the one written under.
            firstId =
              route === "backfill"
                ? core.harness.path.catalog.counters.nextIndexId
                : need(indexes(core)?.find(([name]) => name === "iw"))[2];
            await c.query("BEGIN");
            if (fault === "every invalidation missing") missing();
            // The first index meets the key: built over it, or written under it.
            const first =
              fault === "first invalidation missing" || fault === "retired id reused"
                ? missing()
                : null;
            if (route === "backfill") await c.query("CREATE INDEX iw ON t(k)");
            else await c.query("INSERT INTO t VALUES (1,$1)", [value]);
            first?.mockRestore();
            // While the first index lives (invalid if its key is oversized), another table's
            // logged definition lists its id, or a dropped index's, as its own valid index.
            if (fault === "ALTER of another table lists a live id") {
              ghost("alterTable", "u", firstId);
              await c.query("ALTER TABLE u ADD COLUMN n INTEGER");
              vi.restoreAllMocks();
            }
            // Another table's logged ALTER lists a fresh id, one no build was logged for: the id
            // after the first index's (the committed counter has not seen an uncommitted build).
            // A logged definition lists one of its own index ids twice, the second on another
            // index; or a logged ALTER leaves out the table's own index without a dropIndex.
            if (fault === "CREATE TABLE lists one id twice") {
              ghost("createTable", "v", (logged) => need(logged.indexes[0]).id);
              await c.query("CREATE TABLE v(id INTEGER PRIMARY KEY)");
              vi.restoreAllMocks();
            }
            if (fault === "ALTER lists one id twice") {
              ghost("alterTable", "u", (logged) => need(logged.indexes[0]).id);
              await c.query("ALTER TABLE u ADD COLUMN n INTEGER");
              vi.restoreAllMocks();
            }
            if (fault === "ALTER leaves out an index") {
              vi.spyOn(Catalog.prototype, "change").mockImplementation(function (
                this: Catalog,
                change,
                version,
              ) {
                const result = original.call(this, change, version);
                return {
                  ...result,
                  logged: result.logged.map((entry) =>
                    entry.op !== "alterTable" || entry.table.name !== "u"
                      ? entry
                      : {
                          ...entry,
                          table: {
                            ...entry.table,
                            indexes: entry.table.indexes.filter((index) => index.name !== "ui"),
                          },
                        },
                  ),
                };
              });
              await c.query("ALTER TABLE u ADD COLUMN n INTEGER");
              vi.restoreAllMocks();
            }
            if (fault === "ALTER adds an index it did not build") {
              ghost("alterTable", "u", firstId + 1);
              await c.query("ALTER TABLE u ADD COLUMN n INTEGER");
              vi.restoreAllMocks();
            }
            if (
              fault === "CREATE TABLE lists a live id" ||
              fault === "CREATE TABLE lists a dropped id"
            ) {
              ghost(
                "createTable",
                "v",
                fault === "CREATE TABLE lists a live id" ? firstId : droppedId,
              );
              await c.query("CREATE TABLE v(id INTEGER PRIMARY KEY)");
              vi.restoreAllMocks();
            }
            if (second === "other") await c.query("CREATE INDEX other ON t(k)");
            if (second === "reuse name") {
              await c.query("DROP INDEX iw");
              if (fault === "retired id reused")
                // The allocator hands out the retired id again, live and logged alike.
                vi.spyOn(Catalog.prototype, "change").mockImplementation(function (
                  this: Catalog,
                  change,
                  version,
                ) {
                  const result = original.call(this, change, version);
                  const [logged] = result.logged;
                  if (change.kind !== "createIndex" || logged?.op !== "createIndex") return result;
                  const reused = { ...logged, index: { ...logged.index, id: firstId } };
                  return { catalog: this.apply(reused, version), logged: [reused], id: firstId };
                });
              await c.query("CREATE INDEX iw ON t(k)");
              vi.restoreAllMocks();
              if (fault === "every invalidation missing") missing();
            }
            if (alter) {
              if (fault === "ALTER drops the invalid flag")
                // Only the logged definition forgets the flag; the live catalog keeps it.
                vi.spyOn(Catalog.prototype, "change").mockImplementation(function (
                  this: Catalog,
                  change,
                  version,
                ) {
                  const result = original.call(this, change, version);
                  return {
                    ...result,
                    logged: result.logged.map((entry) =>
                      entry.op !== "alterTable"
                        ? entry
                        : {
                            ...entry,
                            table: {
                              ...entry.table,
                              indexes: entry.table.indexes.map((index) => {
                                const { invalid, ...rest } = index;
                                void invalid;
                                return rest;
                              }),
                            },
                          },
                    ),
                  };
                });
              await c.query("ALTER TABLE t ADD COLUMN n INTEGER");
              vi.restoreAllMocks();
              if (fault === "every invalidation missing") missing();
            }
            if (retire === "drop index") await c.query("DROP INDEX iw");
            if (retire === "drop table") await c.query("DROP TABLE t");
            await c.query("COMMIT");
            vi.restoreAllMocks();
            if (retire !== "drop table") {
              expect((await c.query("SELECT id FROM t WHERE k=$1", [value])).rows()).toEqual([[1]]);
              const live = need(indexes(core));
              if (fault === "none") expect(live.map(([n, i]) => [n, i])).toEqual(expectedIndexes);
              const invalid = new Set(live.filter(([, i]) => i).map(([, , id]) => id));
              if (invalid.size === 2) replayReach.reach("two indexes invalidated in one commit");
              if (second === "other" && live.some(([n]) => n === "iw"))
                replayReach.reach("first index kept beside a second");
              if (second === "reuse name" && live.some(([n, , id]) => n === "iw" && id !== firstId))
                replayReach.reach("name reused under a new id");
            }
            if (recovery === "power-loss image") image = powerLossImage(core.harness.disk);
          } finally {
            vi.restoreAllMocks();
            await active.close();
            await core.close();
          }
          expect(core.harness.governor.usedBytes).toBe(0);
          replayReach.reach(recovery);
          const disk = image ?? core.harness.disk;
          if (refusal !== null) {
            const failure: unknown = await simCore(disk).then(
              async (opened) => {
                await opened.close();
                return null;
              },
              (error: unknown) => error,
            );
            expect(failure).toBeInstanceOf(LogCorruptionError);
            expect((failure as Error).message).toBe(refusal);
            replayReach.reach(
              fault === "first invalidation missing"
                ? "only the first invalidation missing refused"
                : fault === "every invalidation missing"
                  ? "every invalidation missing refused"
                  : fault === "ALTER drops the invalid flag"
                    ? "ALTER dropping the invalid flag refused"
                    : fault === "retired id reused"
                      ? "retired index id reused refused"
                      : fault === "ALTER of another table lists a live id"
                        ? "another table's ALTER listing a live id refused"
                        : fault === "CREATE TABLE lists a live id"
                          ? "CREATE TABLE listing a live id refused"
                          : fault === "CREATE TABLE lists a dropped id"
                            ? "CREATE TABLE listing a dropped id refused"
                            : fault === "ALTER adds an index it did not build"
                              ? "ALTER adding an index it did not build refused"
                              : fault === "CREATE TABLE lists one id twice"
                                ? "CREATE TABLE listing one id twice refused"
                                : fault === "ALTER lists one id twice"
                                  ? "ALTER listing one id twice refused"
                                  : "ALTER leaving out an index refused",
            );
            return;
          }
          const recovered = await simCore(disk);
          active = await connection(recovered);
          try {
            const c = active.client;
            expect((await c.query("SELECT id FROM u")).rows()).toEqual([[7]]);
            const after = indexes(recovered);
            if (retire === "drop table") {
              expect(after).toBeUndefined();
              replayReach.reach("table dropped");
            } else {
              // Presence and validity of every index, as the writer left them.
              expect(need(after).map(([n, i]) => [n, i])).toEqual(expectedIndexes);
              expect((await c.query("SELECT id FROM t")).rows()).toEqual([[1]]);
              expect((await c.query("SELECT id FROM t WHERE k=$1", [value])).rows()).toEqual([[1]]);
              await c.query("INSERT INTO t (id, k) VALUES (2,'b')");
              expect((await c.query("SELECT id FROM t WHERE k='b'")).rows()).toEqual([[2]]);
              replayReach.reach(retire === "keep" ? "index kept" : "index dropped");
              const invalid = need(after).filter(([, i]) => i);
              if (invalid.length > 0) {
                replayReach.reach(
                  route === "backfill" ? "backfill invalidates" : "insert invalidates",
                );
                if (alter) replayReach.reach("unrelated ALTER keeps the invalid flag");
                replayReach.reach("kept invalidated index recovers");
              } else if (after?.length) replayReach.reach("short key stays valid");
            }
            if (oversized && retire !== "keep")
              replayReach.reach("retired invalidated index recovers");
          } finally {
            await active.close();
            await recovered.close();
          }
          expect(recovered.harness.governor.usedBytes).toBe(0);
        },
      ),
      { seed, numRuns: 160 },
    );
  }, 300_000);

type IndexState = "absent" | "valid" | "invalid";
function indexState(core: StorageCore, table = "t", name = "iw"): IndexState {
  const index = core.harness.path.catalog.tableByName(table)?.indexes.find((i) => i.name === name);
  return index === undefined ? "absent" : index.invalid === true ? "invalid" : "valid";
}

/**
 * Law: an acknowledged commit survives a reopen and a power loss (PostgreSQL: COMMIT is durable),
 * with the state its writer acknowledged. One native transaction deletes (or keeps) a row whose
 * key is too long for a nonunique index, builds an index, maybe drops it, truncates the table and
 * maybe inserts a row. The body leaves out the delete the truncate discards, so replay cannot
 * rebuild the rows the build saw; recovery must open, with the index present or absent, and valid
 * or invalid, as the writer left it, and the rows after the truncate must answer by index.
 * The truncate replaces only its own table's storage: a build on another table earlier in the
 * same body that met an oversized key without logging its invalidation is still refused
 * (RULINGS #112 r2: do not clear debts on truncate), unless that table is truncated later too.
 */
for (const seed of seedsFor("next-truncate-replaces-build", [0xb520, 0xb521]))
  it(`replays a build that a later truncate replaces (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.boolean(),
        fc.boolean(),
        fc.boolean(),
        fc.constantFrom("none" as const, "short" as const, "oversized" as const),
        fc.constantFrom("x", "\u0800"),
        fc.constantFrom("WAL reopen" as const, "power-loss image" as const),
        fc.boolean(),
        fc.boolean(),
        fc.constantFrom("none" as const, "logged" as const, "unlogged" as const),
        async (kept, unique, drop, after, glyph, recovery, truncateFirst, other, otherBuild) => {
          // The writer refuses an oversized key a unique index meets; nothing commits.
          fc.pre(
            !unique ||
              !(truncateFirst ? after === "oversized" : kept || (after === "oversized" && !drop)),
          );
          truncateReach.beginHistory();
          const long = text(13107, glyph),
            later = after === "oversized" ? text(16384, glyph) : "b";
          // Independent of the engine: the index goes invalid when its build or a later insert
          // meets an oversized key while it exists.
          const expected: IndexState = drop
            ? "absent"
            : (kept && !truncateFirst) || after === "oversized"
              ? "invalid"
              : "valid";
          const rows = after === "none" ? [] : [[2]];
          // Another table's build over its oversized row, first in the body: invalid when the
          // writer logs it; with the invalidation unlogged (a writer fault) replay must refuse,
          // unless u's own later truncate replaces that build (then it stays valid, as written).
          const otherIndex: IndexState =
            otherBuild === "none" ? "absent" : otherBuild === "logged" ? "invalid" : "valid";
          const refusal = otherBuild === "unlogged" && !other;
          const core = await simCore();
          let image: Harness["disk"] | null = null,
            active = await connection(core);
          try {
            await active.client.query("CREATE TABLE t(id INTEGER PRIMARY KEY,k TEXT)");
            await active.client.query("CREATE TABLE u(id INTEGER PRIMARY KEY,k TEXT)");
            await active.client.query("INSERT INTO u VALUES (7,'u7')");
            if (otherBuild !== "none")
              await active.client.query("INSERT INTO u VALUES (8,$1)", [long]);
            await active.client.query("INSERT INTO t VALUES (1,$1)", [long]);
            // The SQL executor does not lower TRUNCATE yet: the native path.
            const tx = await core.harness.path.begin(),
              t = need(tx.catalog.tableByName("t"));
            const step = async (work: (s: ReturnType<typeof tx.statement>) => unknown) => {
              const s = tx.statement({ rules });
              await work(s);
              await s.end();
            };
            try {
              if (otherBuild !== "none") {
                const u = need(tx.catalog.tableByName("u"));
                const fault =
                  otherBuild === "unlogged"
                    ? vi
                        .spyOn(StatementImpl.prototype, "invalidateIndexes")
                        .mockImplementation(() => undefined)
                    : null;
                await step((s) =>
                  s.changeCatalog({
                    kind: "createIndex",
                    index: {
                      name: "iu",
                      role: "secondary",
                      tableId: u.id,
                      columnIds: [need(u.columns[1]).id],
                      unique: false,
                    },
                  }),
                );
                fault?.mockRestore();
              }
              if (!kept) await step((s) => s.table(t.id).delete(batch(locators([0], t.id)), null));
              const truncate = async () => {
                await step((s) => s.changeCatalog({ kind: "truncateTable", tableId: t.id }));
                if (after !== "none")
                  await step((s) => s.table(t.id).insert(batch(ints([2]), texts([later])), null));
              };
              // Truncated first, the build sees the rows after the truncate and must keep them.
              if (truncateFirst) await truncate();
              let id = 0;
              await step(async (s) => {
                id = need(
                  (
                    await s.changeCatalog({
                      kind: "createIndex",
                      index: {
                        name: "iw",
                        // A user's index, as CREATE [UNIQUE] INDEX makes it: role "unique" would
                        // mean a UNIQUE constraint owns it, and its drop would be refused (2BP01).
                        role: "secondary",
                        tableId: t.id,
                        columnIds: [need(t.columns[1]).id],
                        unique,
                      },
                    })
                  ).id,
                );
              });
              if (drop) await step((s) => s.changeCatalog({ kind: "dropIndex", indexId: id }));
              if (!truncateFirst) await truncate();
              // Another table truncated after the build: it must not decide this table's build.
              const u = need(tx.catalog.tableByName("u")).id;
              if (other) await step((s) => s.changeCatalog({ kind: "truncateTable", tableId: u }));
              const receipt = await tx.commit(null);
              await receipt.durable;
            } catch (error) {
              tx.rollback();
              throw error;
            }
            expect(indexState(core), "the writer's index").toBe(expected);
            expect(indexState(core, "u", "iu"), "the writer's other index").toBe(otherIndex);
            expect((await active.client.query("SELECT id FROM t ORDER BY id")).rows()).toEqual(
              rows,
            );
            if (recovery === "power-loss image") image = powerLossImage(core.harness.disk);
          } finally {
            vi.restoreAllMocks();
            await active.close();
            await core.close();
          }
          if (refusal) {
            const failure: unknown = await simCore(image ?? core.harness.disk).then(
              async (opened) => {
                await opened.close();
                return null;
              },
              (error: unknown) => error,
            );
            expect(failure).toBeInstanceOf(LogCorruptionError);
            expect((failure as Error).message).toBe(
              "Oversized nonunique key lacks logged invalidation",
            );
            truncateReach.reach("another table's unlogged build refused");
            truncateReach.reach(recovery);
            return;
          }
          const recovered = await simCore(image ?? core.harness.disk);
          active = await connection(recovered);
          try {
            const c = active.client;
            expect(indexState(recovered), "the recovered index").toBe(expected);
            expect(indexState(recovered, "u", "iu"), "the recovered other index").toBe(otherIndex);
            expect((await c.query("SELECT id FROM u ORDER BY id")).rows()).toEqual(
              other ? [] : otherBuild === "none" ? [[7]] : [[7], [8]],
            );
            expect((await c.query("SELECT id FROM u WHERE k='u7'")).rows()).toEqual(
              other ? [] : [[7]],
            );
            expect((await c.query("SELECT id FROM t ORDER BY id")).rows()).toEqual(rows);
            expect((await c.query("SELECT id FROM t WHERE k=$1", [later])).rows()).toEqual(rows);
            expect((await c.query("SELECT id FROM t WHERE k=$1", [long])).rows()).toEqual([]);
            await c.query("INSERT INTO t VALUES (3,'c')");
            expect((await c.query("SELECT id FROM t WHERE k='c'")).rows()).toEqual([[3]]);
          } finally {
            await active.close();
            await recovered.close();
          }
          truncateReach.reach(
            kept ? "oversized row kept before the build" : "oversized row deleted before the build",
          );
          if (unique) truncateReach.reach("unique build");
          truncateReach.reach(
            expected === "absent"
              ? "index dropped before the truncate"
              : expected === "valid"
                ? "index survives valid"
                : "index survives invalid",
          );
          truncateReach.reach(
            after === "none"
              ? "no row after the truncate"
              : after === "short"
                ? "short row after the truncate"
                : "oversized row after the truncate",
          );
          truncateReach.reach(recovery);
          truncateReach.reach(
            truncateFirst ? "build after the truncate" : "build before the truncate",
          );
          if (other) truncateReach.reach("another table truncated after the build");
          if (otherBuild === "logged") truncateReach.reach("another table's build invalidated");
          if (otherBuild === "unlogged")
            truncateReach.reach("another table's unlogged build replaced by its truncate");
          expect(recovered.harness.governor.usedBytes).toBe(0);
        },
      ),
      { seed, numRuns: 72 },
    );
  }, 300_000);
