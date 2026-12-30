/** Atomic native schema migration. The shipped planner owns proofs and managed-drop policy. */
import {
  ColumnInUseError,
  planMigration,
  isDestructiveStep,
  type AnyTable,
  type SchemaDefinition,
  type PlanMigrationOptions,
  type MigrationPlan,
} from "../../engine/schema.js";
import {
  coerceMigrationBackfill,
  planNativeSchema,
  type NativeBackfillOptions,
} from "../../engine/migration-backfill.js";
import { nativeMigrationHooks } from "../lower/native-migration-hooks.js";
import type { CatalogView } from "../access/catalog.js";
import type { WritePath } from "../access/write-path.js";
import type { StatementPlanner } from "./planner.js";
import { inspectCatalog } from "../lower/catalog-schema.js";
import { lowerMigrationStep, migrationBackfill } from "../lower/migration.js";
import { compileTableRules } from "../exec/rules.js";
import { EXECUTOR_COSTS } from "../exec/executor.js";
import { PlanningError } from "../lower/errors.js";
import type { MemoryGovernor } from "../memory/governor.js";
import { identityMaximum } from "../write/identity-maximum.js";

export interface MigrationOptions extends PlanMigrationOptions {
  readonly allowDestructive?: boolean;
  readonly expectedVersion?: number;
  readonly signal?: AbortSignal;
}
export interface CatalogMigrationResult extends MigrationPlan {
  readonly changedTables: readonly number[];
}
/** The steps that take `catalog` to `definition`; none when it is there already. */
function planCatalog(
  catalog: CatalogView,
  definition: SchemaDefinition<readonly AnyTable[]>,
  options: MigrationOptions,
): MigrationPlan {
  if (options.expectedVersion !== undefined && options.expectedVersion !== catalog.version)
    throw new PlanningError("Schema changed while planning migration", "40001");
  const planningOptions: PlanMigrationOptions & NativeBackfillOptions = {
    schemaOwnsDatabase: options.schemaOwnsDatabase === true,
    [coerceMigrationBackfill]: (name, column, value) =>
      migrationBackfill(name, column, value, catalog),
    [planNativeSchema]: nativeMigrationHooks,
  };
  try {
    return planMigration(inspectCatalog(catalog), definition, planningOptions);
  } catch (error) {
    if (!(error instanceof ColumnInUseError)) throw error;
    throw new PlanningError(error.message, "2BP01", { cause: error });
  }
}

export async function migrateCatalog(
  path: WritePath,
  lowerer: StatementPlanner,
  governor: MemoryGovernor,
  definition: SchemaDefinition<readonly AnyTable[]>,
  options: MigrationOptions = {},
): Promise<CatalogMigrationResult> {
  // Full storage refuses every writer, and nothing else can change the catalog meanwhile: a schema
  // the database already has needs no writer. Every page that migrates at start-up asks for this.
  if (path.storageFull != null) {
    const plan = planCatalog(path.catalog, definition, options);
    if (plan.steps.length === 0) return { ...plan, changedTables: [] };
  }
  const transaction = await path.begin(options.signal ? { signal: options.signal } : undefined);
  const context = { statistics: { table: () => null }, costs: EXECUTOR_COSTS };
  try {
    const plan = planCatalog(transaction.catalog, definition, options);
    if (options.allowDestructive !== true && plan.steps.some(isDestructiveStep))
      throw new PlanningError("Migration would destroy data; pass allowDestructive: true", "0A000");
    const changedTables = new Set(transaction.catalog.tables.map((table) => table.id));
    for (const step of plan.steps) {
      options.signal?.throwIfAborted();
      const statement = transaction.statement({
        rules: (id) => {
          const table = statement.catalog.table(id);
          if (!table) throw new PlanningError("Missing migration table", "XX000");
          return compileTableRules(
            table,
            statement.catalog.version,
            lowerer.lowerTableRules(table, statement.catalog),
          );
        },
      });
      try {
        let start: bigint | undefined;
        if (step.kind === "set-auto-increment" && step.enabled) {
          const table = statement.catalog.tableByName(step.tableName),
            column = table?.columns.find((column) => column.name === step.columnName);
          if (!table || !column)
            throw new PlanningError("Missing identity migration column", "42703");
          const holdings =
            statement.waitingHoldings?.bind(statement) ??
            (() => {
              const lent = statement.writerHoldings?.() ?? null;
              return lent === null ? { grants: [] } : { grants: [], lent };
            });
          const grant = await governor.admit({
            label: "migration/identity",
            // Inside a write transaction: the writer holds its floors and the statement its rows,
            // and the wait carries them (memory/README.md "Holder inventory").
            holdsCredit: transaction.holderChain,
            holdings,
            minimumBytes: 4 * 1024 * 1024,
            spillable: false,
            ...(options.signal ? { signal: options.signal } : {}),
          });
          try {
            const view = await statement.view.table(table.id, { budget: grant });
            const maximum = await identityMaximum(statement.view, view, column, grant, () =>
              options.signal?.throwIfAborted(),
            );
            start = maximum !== null && maximum >= 1n ? maximum + 1n : 1n;
          } finally {
            grant.close();
          }
        }
        const change = lowerMigrationStep(step, statement.catalog, lowerer, context, start);
        if (change) await statement.changeCatalog(change);
        await statement.end();
      } catch (error) {
        statement.rollback();
        throw error;
      }
    }
    options.signal?.throwIfAborted();
    for (const table of transaction.catalog.tables) changedTables.add(table.id);
    const receipt = await transaction.commit(null);
    // Relaxed: acknowledged now, and stored later, as every other commit.
    if (path.durability === "strict") await receipt.durable;
    return { ...plan, changedTables: [...changedTables] };
  } catch (error) {
    transaction.rollback();
    throw error;
  }
}
