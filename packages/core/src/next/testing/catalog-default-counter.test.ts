/** Adopting/removing an owned counter clears ordinary-default source metadata (engine/schema.ts). */
import fc from "fast-check";
import { expect, it } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { seedsFor } from "../../testing/seeds.js";
import { CATALOG_DEFAULT_COUNTER_REACH, createReach } from "../../testing/reach.js";
import { inspectCatalog } from "../lower/catalog-schema.js";
import { migrateCatalog } from "../owner/catalog-migration.js";
import { StorageCore } from "./storage-core.js";
for (const seed of seedsFor("next-catalog-default-counter", [0xb7f0, 0xb7f1]))
  it(`clears source identity through counter transitions seed ${String(seed)}`, async () => {
    const reach = createReach("default counter source", CATALOG_DEFAULT_COUNTER_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.boolean(),
        fc.boolean(),
        fc.integer({ min: 1, max: 50 }),
        async (floating, expression, n) => {
          reach.beginHistory();
          const core = await new StorageCore().open();
          const base = () => (floating ? column.number().unique() : column.integer().unique());
          const initial = schema([
            table("counter", { id: expression ? base().defaultSql(String(n)) : base().default(n) }),
          ]);
          const automatic = schema([table("counter", { id: base().autoIncrement() })]);
          const plain = schema([table("counter", { id: base() })]);
          const expectedInitialDefault = expression
            ? { kind: "expression" as const, sql: String(n) }
            : { kind: "literal" as const, value: n };
          const migrate = (def: Parameters<typeof migrateCatalog>[3]) =>
            migrateCatalog(core.harness.path, core.lowerer, core.harness.governor, def);
          try {
            for (const [def, expectedDefault] of [
              [initial, expectedInitialDefault],
              [automatic, { kind: "autoincrement" as const }],
              [plain, undefined],
              [initial, expectedInitialDefault],
            ] as const) {
              await migrate(def);
              expect(
                inspectCatalog(core.harness.path.catalog).tables[0]?.columns[0]?.defaultValue,
              ).toEqual(expectedDefault);
              if (def === automatic) {
                expect(
                  core.harness.path.catalog.tables[0]?.columns[0]?.defaultSource,
                ).toBeUndefined();
                reach.reach("adopt counter");
              }
              if (def === plain) {
                expect(
                  core.harness.path.catalog.tables[0]?.columns[0]?.defaultSource,
                ).toBeUndefined();
                reach.reach("remove counter");
              }
              await core.reopen();
              expect((await migrate(def)).steps).toEqual([]);
            }
            reach.reach(floating ? "float counter" : "integer counter");
            reach.reach(expression ? "expression" : "literal");
            reach.reach("reopen idempotent");
          } finally {
            await core.close();
          }
          expect(core.harness.governor.usedBytes).toBe(0);
          reach.reach("zero resources");
        },
      ),
      {
        seed,
        numRuns: 8,
        examples: [
          [false, false, 1],
          [false, true, 2],
          [true, false, 3],
          [true, true, 4],
        ],
      },
    );
    reach.assertReached();
  }, 120_000);
