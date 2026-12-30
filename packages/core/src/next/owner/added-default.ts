/**
 * The value existing rows read in a column that `ALTER TABLE ... ADD COLUMN ... DEFAULT` adds.
 *
 * PostgreSQL evaluates a default that is not volatile once, when the column is added, and every
 * row already there has that one value (its ALTER TABLE page, "Notes"). It is computed here, when
 * the statement runs, by the kernels that compute the same default for an INSERT: lowering may not
 * import them, and it has no statement time for `now()`.
 */
import { sqlAddedValue } from "../access/added-value.js";
import type { CatalogChange } from "../access/catalog.js";
import type { Statement } from "../access/modify.js";
import type { HolderChain, MemoryGovernor } from "../memory/governor.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { retryGuard } from "../memory/retry-guard.js";
import { compileExpr } from "../exec/kernels/compile.js";
import { ExpressionMemoryError, OutputArena } from "../exec/kernels/vectors.js";
import { clockParameter } from "../exec/parameters.js";
import { RowExpressionHost } from "../exec/row-expr-host.js";
import { storableMissingValue } from "../lower/ddl.js";
import { PlanningError } from "../lower/errors.js";
import { decimalLiteral, numericSpecialLiteral } from "../lower/literals.js";
import type { AddedDefault } from "../lower/lowerer.js";
import {
  checkValueBytes,
  gatherExactColumn,
  sourceSlot,
  type SourceSlot,
} from "../write/columns.js";
import type { ByteCharge } from "../vector/varlen.js";
import {
  coefficientAt,
  scaleAt,
  specialAt,
  type Batch,
  type FlatVector,
  type Vector,
} from "../vector/vector.js";

const FIRST_BYTES = 64 * 1024;
const ONE_ROW: Batch = { length: 1, columns: [], selection: null };

export interface AddedDefaultScope {
  readonly statement: Statement;
  readonly holderChain: HolderChain;
  readonly governor: MemoryGovernor;
  readonly statementTime: bigint;
  readonly signal: AbortSignal;
}

/** `change` with the value existing rows read in the added column. */
export async function withAddedDefault(
  change: CatalogChange,
  added: AddedDefault,
  scope: AddedDefaultScope,
): Promise<CatalogChange> {
  if (change.kind !== "alterTable") throw new TypeError("An added default needs ALTER TABLE");
  const { statement, governor, signal } = scope;
  const guard = retryGuard("added column default");
  for (let bytes = FIRST_BYTES; ;) {
    // Progress: each retry asks for more.
    guard.round(bytes);
    signal.throwIfAborted();
    let used = 0,
      denied = 0;
    const grant = await governor.admit({
      label: "alter/added-default",
      // Inside a write transaction: the wait carries what the writer and the statement hold.
      holdsCredit: scope.holderChain,
      holdings:
        statement.waitingHoldings?.bind(statement) ??
        (() => {
          const lent = statement.writerHoldings?.() ?? null;
          return lent === null ? { grants: [] } : { grants: [], lent };
        }),
      minimumBytes: bytes,
      spillable: false,
      signal,
    });
    try {
      if (added.volatile) {
        const table = await statement.view.table(change.tableId, { budget: grant });
        if (table.liveRowCount > 0)
          throw new PlanningError(
            `ALTER TABLE cannot add column "${added.name}" with a volatile default (random(), gen_random_uuid(), nextval(), clock_timestamp()) to a table that has rows, because each row needs a value of its own; add the column without the default, fill it with UPDATE, then use ALTER COLUMN SET DEFAULT`,
            "0A000",
          );
        return change;
      }
      const charge: ByteCharge = {
        allocate: (n) => {
          if (!grant.allocate(n)) {
            denied = Math.max(denied, used + n);
            return false;
          }
          used += n;
          return true;
        },
        free: (n) => {
          used -= n;
          grant.free(n);
        },
      };
      const missing = await evaluate(added, scope, charge);
      return {
        ...change,
        table: {
          ...change.table,
          columns: change.table.columns.map((column, at) =>
            at === added.column
              ? { ...column, missing: missing === null ? null : sqlAddedValue(missing) }
              : column,
          ),
        },
      };
    } catch (error) {
      if (!(error instanceof ExpressionMemoryError) || denied === 0) throw error;
      if (denied > governor.capBytes)
        throw new MemoryAdmissionError("alter/added-default", denied, governor.capBytes);
      bytes = Math.max(denied, Math.min(2 * bytes, Math.floor(governor.capBytes / 4)));
    } finally {
      grant.close();
    }
  }
}

async function evaluate(
  added: AddedDefault,
  { signal, statementTime }: AddedDefaultScope,
  charge: ByteCharge,
): Promise<FlatVector | null> {
  const arena = new OutputArena(charge, 1);
  try {
    const host = new RowExpressionHost(arena, { signal });
    const kernel = compileExpr(added.expr, {
      arena,
      params: { slots: [clockParameter({ kind: "timestamp", zoned: true }, statementTime)] },
      input: [],
    });
    return ownedValue(
      await host.evalAsync(() => kernel.evaluate(ONE_ROW, null)),
      added,
      (bytes) => {
        arena.take(bytes);
      },
    );
  } finally {
    arena.close();
  }
}

/** The one value as the catalog keeps it: a vector of its own, exactly its size. */
function ownedValue(
  value: Vector,
  added: AddedDefault,
  take: (bytes: number) => void,
): FlatVector | null {
  const { type } = added.expr;
  const slot: SourceSlot = { flat: null, index: -1 };
  sourceSlot(value, 0, slot);
  if (slot.index < 0) return null;
  checkValueBytes(value, null, 1, added.name);
  const { data } = slot.flat;
  if (data.layout !== "decimal")
    return gatherExactColumn(type, 1, (_, out) => sourceSlot(value, 0, out), take);
  const special = specialAt(data, slot.index);
  const literal =
    special === 0
      ? decimalLiteral(coefficientAt(data, slot.index), scaleAt(data, slot.index), type)
      : numericSpecialLiteral(
          special === 1 ? "NaN" : special === 2 ? "Infinity" : "-Infinity",
          type,
        );
  if (literal.op !== "literal") throw new TypeError("Expected a NUMERIC literal");
  return storableMissingValue(literal.value);
}
