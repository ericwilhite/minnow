/** Owner-layer offline snapshot bridges (`write/` cannot import `lower/` or `exec/`). */
import type { CatalogView, TableDef } from "../access/catalog.js";
import type { FtsWriteRenderer } from "../access/fts-write.js";
import { ftsValue, FTS_WORKSPACE_BYTES } from "../exec/fts-value.js";
import { ExpressionMemoryError } from "../exec/kernels/vectors.js";
import { bindTableRules } from "../exec/row-rules.js";
import { compileTableRules } from "../exec/rules.js";
import { SnapshotBudgetError, SnapshotFormatError, type SnapshotWork } from "../format/snapshot.js";
import { ftsSemantics } from "../fts-config.js";
import { columnsRead } from "../ir/columns-read.js";
import { lowerTableRules } from "../lower/rules.js";
import type { ByteBudget } from "../storage/extents.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { Batch } from "../vector/vector.js";
import { SNAPSHOT_BLOCK_ROWS } from "../write/snapshot-column.js";
import type {
  SnapshotCheckValidator,
  SnapshotTableCheckEvaluator,
} from "../write/snapshot-load.js";
import { SnapshotAccount } from "../write/snapshot-stage.js";

function checksOnlyTable(table: TableDef): TableDef {
  return {
    ...table,
    columns: table.columns.map((column) =>
      column.defaultSql === null && column.generatedSql === null && column.identitySequence === null
        ? column
        : {
            ...column,
            defaultSql: null,
            generatedSql: null,
            identitySequence: null,
          },
    ),
  };
}

function compileChecks(catalog: CatalogView, table: TableDef) {
  const checkTable = checksOnlyTable(table);
  try {
    const expressions = lowerTableRules(checkTable, catalog);
    const rules = compileTableRules(checkTable, catalog.version, expressions);
    const readIndices = columnsRead(expressions.checks.map((entry) => entry.condition));
    const requiredColumnIds: ReadonlySet<number> | null =
      readIndices === null
        ? null
        : new Set(
            [...readIndices]
              .map((index) => table.columns[index]?.id)
              .filter((id): id is number => id !== undefined),
          );
    return { rules, requiredColumnIds };
  } catch (error) {
    throw new SnapshotFormatError(
      `Invalid CHECK constraint on table "${table.name}": ${error instanceof Error ? error.message : String(error)}`,
    );
  }
}

export function createSnapshotCheckValidator(): SnapshotCheckValidator {
  return {
    validateCatalog(catalog: CatalogView): void {
      for (const table of catalog.tables) {
        if (table.checks.length > 0) compileChecks(catalog, table);
      }
    },
    prepare(
      catalog: CatalogView,
      table: TableDef,
      budget: ByteBudget,
      work: SnapshotWork,
    ): SnapshotTableCheckEvaluator {
      const { rules, requiredColumnIds } = compileChecks(catalog, table);
      const account = new SnapshotAccount(budget);
      let denied = 0;
      const charge: ByteCharge = {
        allocate(bytes: number): boolean {
          if (!account.allocate(bytes)) {
            denied = bytes;
            return false;
          }
          return true;
        },
        free(bytes: number): void {
          account.free(bytes);
        },
      };
      let bound: ReturnType<typeof bindTableRules>;
      try {
        bound = bindTableRules(rules, charge, {
          capacity: SNAPSHOT_BLOCK_ROWS,
          ...(work.signal === undefined ? {} : { signal: work.signal }),
        });
      } catch (error) {
        account.close();
        if (error instanceof ExpressionMemoryError && denied > 0)
          throw new SnapshotBudgetError(denied);
        throw error;
      }
      let closed = false;
      return {
        requiredColumnIds,
        checkBatch(batch: Batch): void {
          denied = 0;
          try {
            const failure = bound.check(batch, null);
            if (failure !== null) {
              const def = table.checks.find((c) => c.id === failure.checkId);
              throw new SnapshotFormatError(
                `Imported row violates CHECK constraint "${def?.name ?? String(failure.checkId)}" on table "${table.name}"`,
              );
            }
          } catch (error) {
            if (error instanceof SnapshotFormatError || error instanceof SnapshotBudgetError)
              throw error;
            if (work.signal?.aborted && error === work.signal.reason) throw error;
            if (error instanceof ExpressionMemoryError && denied > 0)
              throw new SnapshotBudgetError(denied);
            throw new SnapshotFormatError(
              `Imported row failed CHECK evaluation on table "${table.name}": ${error instanceof Error ? error.message : String(error)}`,
            );
          } finally {
            bound.retireGenerated();
          }
        },
        close(): void {
          if (closed) return;
          closed = true;
          try {
            bound.close();
          } finally {
            account.close();
          }
        },
      };
    },
  };
}

export function createSnapshotFtsRenderer(): FtsWriteRenderer {
  return {
    ...ftsSemantics(),
    workspaceBytes: FTS_WORKSPACE_BYTES,
    render: ftsValue,
  };
}
