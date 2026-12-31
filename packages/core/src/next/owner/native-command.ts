/** Real native command consumer. Owns funding/bindings through end and graph retirement;
 * caller retains the writer transaction and alone chooses commit/savepoint recovery.
 * Internal owner dispatch only; the public package/default engine is unchanged. */
import { sharedError } from "../errors.js";
import { retryGuard } from "../memory/retry-guard.js";
import type { CatalogView, TableDef } from "../access/catalog.js";
import type { StatementForwarding, TableRules } from "../access/modify.js";
import type { WriteTransaction } from "../access/write-path.js";
import type { PhysicalPlan, ScalarExpr } from "../ir/ir.js";
import type { ParameterValue } from "../exec/executor.js";
import { PlanStaleError, UnsupportedPlanError } from "../exec/errors.js";
import { TriggerBodyRunner } from "../exec/trigger-body.js";
import { compileTableRules } from "../exec/rules.js";
import {
  bindTableRules,
  tableRuleMinimumBytes,
  bindColumnRules,
  columnRuleMinimumBytes,
  type BoundTableRules,
} from "../exec/row-rules.js";
import { tableRuleProgram } from "../exec/rule-program.js";
import {
  clockParameter,
  prepareParameters,
  needsParameterSizing,
  PARAMETER_SIZING_BYTES,
} from "../exec/parameters.js";
import { nativeParameterMinimumBytes } from "../exec/native-parameters.js";
import { StatementImpl, type RowLimit } from "../write/transaction.js";
import { pauseIfDue } from "../task.js";
import { nativeMerge } from "./native-merge.js";
import { NativeCommandReach, nativeCommandReachBytes } from "./command-reach.js";
import {
  NativeCommandRoot,
  nativeCommandRootSetupBytes,
  type NativeRootPreparation,
  type NativeCommandRootScope,
} from "./command-root.js";
import {
  NativeRootCredits,
  NATIVE_ROOT_CREDIT_BYTES,
  openRootCredits,
} from "./native-root-credits.js";
import { NATIVE_INPUT_CAPTURE_BYTES } from "./native-input.js";
import { PREPAID_QUERY_BYTES } from "./prepaid-query.js";
import {
  bodyPreparationBound,
  closurePreparationBound,
  containerPreparationBound,
  rulePreparationBound,
} from "./native-preparation-bound.js";
import { withCopyMeter, type CopyMeter } from "../../engine/copy-meter.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { TriggerBody } from "../access/trigger-def.js";
import type { StatementPlanner, PlannerContext } from "./planner.js";
import { followedBody, type FollowedBodies } from "../lower/key-uses.js";

export interface NativeCommandRequest {
  readonly forwarding?: StatementForwarding;
  readonly transaction: WriteTransaction;
  readonly rootId: number;
  readonly plan: PhysicalPlan;
  readonly parameters: readonly ParameterValue[];
  readonly planner: StatementPlanner;
  readonly context: PlannerContext;
  readonly governor: NativeCommandRootScope["governor"];
  readonly execution: NativeCommandRootScope["execution"];
  readonly signal: AbortSignal;
  /** Set where only a want of memory brings the statement here. */
  readonly rowLimit?: RowLimit | null;
  /** Trigger bodies that name an old key, with the current one. */
  readonly bodies?: FollowedBodies | null;
}
export interface NativeCommandResult {
  readonly rowCount: number;
  /** Conservative invalidation reach, never mutation counts derived from repeat tracking. */
  readonly tables: readonly number[];
}
interface Binding {
  readonly table: TableDef;
  readonly program: TableRules;
  readonly minimum: number;
  rules: BoundTableRules | null;
}
/**
 * What this runtime cannot run, found before it writes anything. The row hooks
 * (row-trigger-hooks.ts) run it where they can.
 */
export class NativeRefusal extends UnsupportedPlanError {}
function refuse(feature: string): never {
  throw new NativeRefusal(feature, { construct: "native modification" });
}
/** What `rowHookTables` (row-trigger-hooks.ts) turns down. */
export const rowHooksRefusal = (clause: string): string =>
  `${clause} with cascaded or nested triggers, or with a BEFORE trigger that writes rows referencing the table`;

const BUILT = ["array", "json", "decimal", "text", "bytes", "enum"];
const builds = (expr: ScalarExpr): boolean => BUILT.includes(expr.type.kind);
/**
 * Whether `expr` needs memory that depends on the row, beside what `tableRuleMinimumBytes` counts:
 * it builds text, NUMERIC, JSON or arrays, or matches a pattern. Text that is only compared is read
 * where it is.
 */
function grows(expr: ScalarExpr): boolean {
  switch (expr.op) {
    case "column":
    case "literal":
      return ["array", "json", "decimal"].includes(expr.type.kind);
    case "compare":
    case "distinctFrom":
      return grows(expr.left) || grows(expr.right);
    case "not":
    case "isNull":
      return grows(expr.arg);
    case "inList":
      return grows(expr.arg) || expr.list.some(grows);
    case "and":
    case "or":
    case "call":
      return builds(expr) || expr.args.some(grows);
    case "cast":
      return builds(expr) || builds(expr.input) || grows(expr.input);
    case "case":
      return (
        builds(expr) ||
        expr.branches.some(({ when, then }) => grows(when) || grows(then)) ||
        (expr.otherwise !== null && grows(expr.otherwise))
      );
    default:
      return true;
  }
}
function minimum(binding: Pick<Binding, "table" | "program">): number {
  return tableRuleProgram(binding.program)
    ? tableRuleMinimumBytes(binding.program, 1)
    : columnRuleMinimumBytes(binding.table, 1);
}
/** What no row trigger runtime supports: 0A000. Also asked of a body before a batched run. */
export function checkPlan(plan: PhysicalPlan): void {
  const root = plan.root;
  if (
    root.op !== "modify" ||
    !["insert", "update", "delete", "merge"].includes(root.kind) ||
    root.onConflict ||
    root.returning ||
    plan.columns.length
  )
    refuse(rowHooksRefusal("RETURNING or ON CONFLICT"));
  // The memory of one query at a time is prepaid.
  if (plan.ftsQueries?.length || plan.initPlans.length)
    refuse(rowHooksRefusal("MATCH, or a subquery that reads no outer column,"));
}
/** The plan the command runs: MERGE has its own (native-merge.ts). */
function commandPlan(plan: PhysicalPlan, catalog: CatalogView): PhysicalPlan {
  const { root } = plan;
  if (root.op !== "modify" || root.kind !== "merge") return plan;
  const table = catalog.table(root.tableId);
  if (table === undefined) throw new TypeError("Missing MERGE table");
  return (
    nativeMerge(plan, table) ??
    refuse(rowHooksRefusal("MERGE that takes values from one sequence in two places,"))
  );
}
interface Want {
  readonly metadata: number;
  readonly rules: number;
  readonly parameters: number;
  /** The known need behind a doubled reservation, admitted instead if doubling overshoots. */
  readonly need?: number | undefined;
}
/** The initial reservation, as a multiple of the base shares over a static reach superset. */
export const PREPARATION_INITIAL_FACTOR = 2;
/** Raised by the preparation meter; the attempt that sees it is discarded and retried. */
const preparationShort = sharedError(() => new Error("Native preparation reservation exceeded"));

/** Lowers one stored trigger body with its base share and every copy metered (shared with the
 * calibration tests, so they check the same path). */
export function lowerBodyMetered(
  request: Pick<NativeCommandRequest, "planner" | "context" | "bodies">,
  catalog: NativeCommandRequest["context"]["catalog"],
  body: TriggerBody,
  meter: CopyMeter,
): ReturnType<StatementPlanner["lower"]> {
  const { sql, ...followed } = followedBody(request.bodies, body, catalog);
  meter.charge(bodyPreparationBound({ ...body, sql }, followed.catalog));
  const lowered = withCopyMeter(meter, () =>
    request.planner.lower(sql, {
      ...request.context,
      ...followed,
      parameterTypes: body.bindings.map((binding) => binding.type),
    }),
  );
  return lowered;
}
interface Prepared {
  readonly preparation: NativeRootPreparation;
  readonly fixedMetadata: number;
  readonly ruleBytes: number;
}
/** The complete initial working set last needed by a cached root plan for one catalog. Lets
 * the next execution admit it at once instead of learning it by one released attempt. */
const learnedWants = new WeakMap<PhysicalPlan, Want>();
/** What a plan learns from a completed preparation: its measured need, never the padding of
 * the reservation that found it, and no parameter bytes (each execution sizes its own). */
export function learnedEntry(prepared: {
  readonly fixedMetadata: number;
  readonly ruleBytes: number;
}): Want {
  return {
    metadata: prepared.fixedMetadata,
    need: prepared.fixedMetadata,
    rules: prepared.ruleBytes,
    parameters: 0,
  };
}
/** Test view of a plan's learned preparation entry (its measured need, without padding). */
export function learnedNativePreparation(plan: PhysicalPlan): Readonly<Want> | undefined {
  return learnedWants.get(plan);
}
/** Catalog view masking nonunique indexes invalidated mid-command so retried trigger bodies
 * lower sequential scans instead of referencing indexes that earlier rows will invalidate. */
function maskInvalidIndexes(catalog: CatalogView, masked: ReadonlySet<number>): CatalogView {
  if (masked.size === 0) return catalog;
  const maskTable = (table: TableDef | undefined): TableDef | undefined =>
    !table?.indexes.some((index) => masked.has(index.id))
      ? table
      : {
          ...table,
          indexes: table.indexes.map((index) =>
            masked.has(index.id) ? { ...index, invalid: true as const } : index,
          ),
        };
  const tables = catalog.tables.map((table) => maskTable(table) ?? table);
  return {
    version: catalog.version,
    tables,
    sequences: catalog.sequences,
    views: catalog.views,
    types: catalog.types,
    fts: catalog.fts,
    triggers: catalog.triggers,
    type: (id) => catalog.type(id),
    typeByName: (name) => catalog.typeByName(name),
    table: (id) => maskTable(catalog.table(id)),
    tableByName: (name) => maskTable(catalog.tableByName(name)),
    sequence: (id) => catalog.sequence(id),
  };
}

/** Runs a qualified ordinary-owner modification. Returns the root count and
 * invalidation reach; no child-count approximation is made. */
export async function executeNativeCommand(
  request: NativeCommandRequest,
): Promise<NativeCommandResult> {
  const maskedInvalid = new Set<number>();
  for (;;) {
    const attempt = await executeNativeCommandAttempt(request, maskedInvalid);
    if ("retryInvalidated" in attempt) {
      for (const id of attempt.retryInvalidated) maskedInvalid.add(id);
      continue;
    }
    return attempt;
  }
}

async function executeNativeCommandAttempt(
  request: NativeCommandRequest,
  maskedInvalid: ReadonlySet<number>,
): Promise<NativeCommandResult | { readonly retryInvalidated: readonly number[] }> {
  const { transaction, signal, governor } = request;
  signal.throwIfAborted();
  checkPlan(request.plan);
  const catalog = transaction.catalog;
  if (catalog !== request.context.catalog || catalog.version !== request.plan.catalogVersion)
    throw new TypeError("Stale native command catalog");
  const plan = commandPlan(request.plan, catalog);
  const bindings: Binding[] = [];
  const statement = transaction.statement({
    signal,
    ...(request.forwarding === undefined ? {} : { forwarding: request.forwarding }),
    rules: (id) => {
      const binding = bindings.find((binding) => binding.table.id === id);
      if (!binding?.rules) throw new TypeError("Unbound native command rules");
      return binding.rules;
    },
  });
  if (!(statement instanceof StatementImpl)) {
    statement.rollback();
    throw new TypeError("Native commands require the native statement provider");
  }
  statement.rowLimit = request.rowLimit ?? null;
  let credits: NativeRootCredits | null = null,
    reach: NativeCommandReach | null = null,
    root: NativeCommandRoot | null = null,
    retained = 0;
  let result: NativeCommandResult = { rowCount: 0, tables: [] },
    failure: { reason: unknown } | null = null;
  const cleanup: unknown[] = [];
  try {
    credits = await openRootCredits({ governor, statement, signal });
    const paid = credits;
    statement.rootGrants = () => paid.grants;
    // Metered preparation with a growing reservation. The meter charges each base share (linear
    // in stored text, native-preparation-bound.ts) and every copy the parser, optimizer and
    // lowering make of one source subtree (engine/copy-meter.ts) to the root's metadata before
    // it is allocated. When a charge does not fit, the attempt aborts: every attempt object and
    // charge is released, and the reservation is admitted again from nothing at
    // max(known need, min(2 x previous, cap)). Built-size workspaces (setup, rules, parameters)
    // are checked without waiting the same way. No wait holds preparation; attempts are at most
    // ceil(log2(cap / initial)) + 1; only a need above the cap is a typed 53200. The final
    // reservation is learned per cached root plan, so a later execution admits it at once.
    const reachBytes = nativeCommandReachBytes(catalog),
      base = NATIVE_ROOT_CREDIT_BYTES + reachBytes,
      closure = closurePreparationBound(catalog, (plan.root as { tableId: number }).tableId);
    // The initial size is an estimate; only control and reach are a certain need, so an
    // estimate that cannot be granted falls back to them rather than refusing.
    // Parameter sizing depends on this execution's values, never on a cached plan's last run.
    // A learned entry is the plan's measured need, without the doubling padding that found it:
    // reuse admits exactly that, so it neither waits for nor is refused over unused padding.
    // Size this execution's parameters first, in their own admission holding nothing, so every
    // attempt admits their exact bytes. Sizing retains nothing once it returns.
    if (needsParameterSizing(plan, request.parameters))
      await paid.reserve({ parameters: PARAMETER_SIZING_BYTES }, signal);
    const parameters = await prepareParameters(
      plan,
      request.parameters,
      signal,
      governor.capBytes,
      paid.parameters,
    );
    if (paid.parameters.allocated) throw new TypeError("Parameter sizing retained credit");
    paid.releaseAll();
    const learned = learnedWants.get(plan);
    let want: Want = learned
      ? { ...learned, parameters: parameters.bytes }
      : {
          metadata: Math.min(governor.capBytes, base + PREPARATION_INITIAL_FACTOR * closure.bytes),
          need: base,
          rules: 0,
          parameters: parameters.bytes,
        };
    let prepared: Prepared | null = null;
    const guard = retryGuard("native trigger preparation");
    while (!prepared) {
      // Progress: each retry asks for a larger reservation.
      guard.round(want.metadata);
      signal.throwIfAborted();
      await admit(want, want.need ?? want.metadata);
      const outcome = await prepareWithin();
      if ("retry" in outcome) {
        paid.releaseAll();
        if (want.metadata >= governor.capBytes && outcome.retry.metadata > want.metadata)
          throw new MemoryAdmissionError(
            "native trigger preparation",
            outcome.retry.metadata,
            governor.capBytes,
          );
        want = {
          metadata: Math.max(
            outcome.retry.metadata,
            Math.min(2 * want.metadata, governor.capBytes),
          ),
          need: outcome.retry.metadata,
          rules: Math.max(want.rules, outcome.retry.rules),
          parameters: parameters.bytes,
        };
      } else prepared = outcome;
    }
    learnedWants.set(plan, learnedEntry(prepared));
    const { preparation } = prepared;
    if (
      !paid.cover({
        metadata: prepared.fixedMetadata,
        rules: prepared.ruleBytes,
        parameters: parameters.bytes,
      })
    )
      throw new TypeError("Native preparation lost its admitted credit");
    /** Admits `target`; when doubling overshot what the cap can ever grant beside the writer,
     * admits the known need instead, so a refusal means the need itself is above the cap. */
    async function admit(target: Want, need: number): Promise<void> {
      const { rules, parameters } = target;
      let { metadata } = target;
      for (;;) {
        try {
          await paid.reserve({ metadata, rules, parameters }, signal);
          want = { ...want, metadata };
          return;
        } catch (error) {
          // The refusal reports the joint minimum it could not fit under the cap; the largest
          // reservation that fits beside the writer is that much smaller. A known need above
          // it is a real refusal.
          if (!(error instanceof MemoryAdmissionError) || metadata <= need) throw error;
          const fit = metadata - Math.max(1, error.bytes - error.capacity);
          if (fit < need) throw error;
          paid.releaseAll();
          metadata = fit;
        }
      }
    }
    async function prepareWithin(): Promise<Prepared | { retry: Want }> {
      const triggers: Array<NativeRootPreparation["triggers"][number]> = [],
        defaults: Array<NativeRootPreparation["defaults"][number]> = [];
      let ruleBytes = 0,
        prelude =
          NATIVE_INPUT_CAPTURE_BYTES + PREPAID_QUERY_BYTES + nativeParameterMinimumBytes(plan),
        preparationBytes = 0,
        short: number | null = null;
      // Charges before allocating; a shortfall aborts the attempt wherever it is raised.
      const meter: CopyMeter = {
        charge(bytes) {
          if (short !== null) throw preparationShort();
          if (!Number.isSafeInteger(bytes) || bytes < 0) throw new RangeError("Invalid charge");
          if (!paid.metadata.allocate(bytes)) {
            short = preparationBytes + bytes;
            throw preparationShort();
          }
          retained += bytes;
          preparationBytes += bytes;
        },
      };
      const release = (): void => {
        bindings.length = 0;
        reach?.close();
        reach = null;
        if (retained) paid.metadata.free(retained);
        retained = 0;
        if (paid.parameters.allocated) paid.parameters.free(paid.parameters.allocated);
      };
      try {
        reach = await NativeCommandReach.prepare(
          catalog,
          plan.root as Extract<PhysicalPlan["root"], { op: "modify" }>,
          paid.metadata,
          { signal },
        );
        const prepared = reach;
        const tables = prepared.tables.map((id) => {
          const table = catalog.table(id);
          if (!table) throw new TypeError("Missing native command table");
          return table;
        });
        let bodyCount = 0;
        for (const definition of prepared.triggers) bodyCount += definition.statements.length;
        // Preparation object, its arrays, one binding/trigger entry each, and the clock.
        meter.charge(containerPreparationBound(tables.length, prepared.triggers.length, bodyCount));
        const clock = clockParameter(
          { kind: "timestamp", zoned: true },
          request.execution.statementTime,
        );
        for (const table of tables) {
          signal.throwIfAborted();
          meter.charge(rulePreparationBound(table));
          const expr = withCopyMeter(meter, () => request.planner.lowerTableRules(table, catalog)),
            program = compileTableRules(table, catalog.version, expr);
          const rows: Array<NativeRootPreparation["defaults"][number]> = [];
          for (const column of table.columns)
            if (column.generatedSql === null)
              rows.push({
                tableId: table.id,
                columnId: column.id,
                expr: expr.defaults?.find((d) => d.columnId === column.id)?.expr ?? null,
              });
          const bytes = minimum({ table, program });
          bindings.push({ table, program, minimum: bytes, rules: null });
          ruleBytes += bytes;
          for (const row of rows) defaults.push(row);
        }
        const bodyCatalog = maskInvalidIndexes(catalog, maskedInvalid);
        for (const definition of prepared.triggers) {
          const table = catalog.table(definition.tableId);
          if (!table) throw new TypeError("Missing native trigger table");
          const bodies: TriggerBodyRunner[] = [];
          for (const body of definition.statements) {
            signal.throwIfAborted();
            const lowered = lowerBodyMetered(request, bodyCatalog, body, meter);
            if (lowered.kind !== "modify") refuse("non-modifying native trigger body");
            checkPlan(lowered.plan);
            const runner = new TriggerBodyRunner(table, body, lowered.plan);
            bodies.push(runner);
            prelude = Math.max(
              prelude,
              NATIVE_INPUT_CAPTURE_BYTES +
                PREPAID_QUERY_BYTES +
                nativeParameterMinimumBytes(runner.plan),
            );
          }
          triggers.push({ definition, bodies });
        }
        // Reach already supplies the UTF8 name/ID order.
        const preparation: NativeRootPreparation = {
          rootId: request.rootId,
          catalog,
          frames: prepared.frames,
          rowEvents: prepared.rowEvents,
          root: plan,
          triggers,
          tableIds: prepared.tables,
          checkTableIds: prepared.checkTables,
          defaults,
          clock,
        };
        const fixedMetadata =
          base + preparationBytes + nativeCommandRootSetupBytes(preparation) + prelude;
        if (
          paid.metadata.held < fixedMetadata ||
          paid.rules.held < ruleBytes ||
          paid.parameters.held < parameters.bytes
        ) {
          release();
          return {
            retry: { metadata: fixedMetadata, rules: ruleBytes, parameters: parameters.bytes },
          };
        }
        return { preparation, fixedMetadata, ruleBytes };
      } catch (error) {
        release();
        // Set by the meter's closure; the aborted call may have wrapped its error, so the meter's
        // record is authoritative.
        const shortfall = short as number | null;
        if (shortfall === null) throw error;
        return { retry: { metadata: base + shortfall, rules: 0, parameters: 0 } };
      }
    }
    const bound = await parameters.bind(paid.parameters, request.execution.statementTime);

    // What a rule builds has the size its row gives it: refused memory, it is computed again from
    // the start with room for all it asked for (native-rows.ts). A room that sufficed is held for the
    // writer too, which computes the rule once more and cannot start again.
    let ruleRoom = prepared.ruleBytes,
      refusedRoom = 0;
    const ruleCharge: ByteCharge = {
      allocate(bytes) {
        if (paid.rules.allocate(bytes)) {
          ruleRoom = Math.max(ruleRoom, paid.rules.allocated);
          return true;
        }
        refusedRoom = Math.max(refusedRoom, paid.rules.allocated + bytes);
        return false;
      },
      free: (bytes) => {
        paid.rules.free(bytes);
      },
    };
    for (const binding of bindings)
      binding.rules = tableRuleProgram(binding.program)
        ? bindTableRules(binding.program, ruleCharge, { capacity: 1, signal })
        : bindColumnRules(binding.table, ruleCharge, { capacity: 1, signal });
    root = await NativeCommandRoot.create({
      ...preparation,
      statement,
      tables: bindings.map((binding) => {
        if (!binding.rules) throw new TypeError("Missing native rule binding");
        return {
          table: binding.table,
          rules: binding.rules,
          growingChecks:
            tableRuleProgram(binding.program)?.checks.some(({ condition }) => grows(condition)) ===
            true,
        };
      }),
      governor,
      signal,
      execution: request.execution,
      funding: {
        metadata: paid.metadata,
        source: paid.source,
        prepareMetadata: (n, s) => paid.prepareMetadata(n, s),
        prepareSource: (n, s) => paid.prepareSource(n, s),
        prepareRules: (_table, _image, _phase, s) => paid.protectRules(ruleRoom, s),
        moreRuleRoom: () => {
          if (refusedRoom <= ruleRoom) return false;
          ruleRoom = Math.max(refusedRoom, Math.min(2 * ruleRoom, governor.capBytes >>> 2));
          refusedRoom = 0;
          return true;
        },
        releaseIdleStep: () => paid.releaseIdleStep(),
        prepareEnd: (s) => paid.prepareEnd(s),
        sourceRoom: () => paid.sourceRoom,
      },
      checkpoint: async () => {
        signal.throwIfAborted();
        const pause = pauseIfDue({ signal });
        if (pause) await pause;
        signal.throwIfAborted();
      },
    });
    const rowCount = await root.run({ slots: bound.slots.slice(0, plan.placeholderCount) });
    await root.end();
    result = { rowCount, tables: preparation.tableIds.slice() };
  } catch (reason) {
    failure = { reason };
  }
  // Keep caller bindings and credit until every producer/queue/image/IO fence completes.
  try {
    await root?.close();
  } catch (error) {
    cleanup.push(error);
  }
  let retryInvalidated: number[] | null = null;
  if (failure && failure.reason instanceof PlanStaleError && cleanup.length === 0) {
    const fresh: number[] = [];
    for (const id of statement.nativeInvalidatedIndexes) if (!maskedInvalid.has(id)) fresh.push(id);
    if (fresh.length > 0) retryInvalidated = fresh;
  }
  if (failure || cleanup.length) {
    try {
      statement.rollback();
    } catch (error) {
      cleanup.push(error);
    }
  }
  for (const binding of bindings) {
    try {
      binding.rules?.close();
    } catch (error) {
      cleanup.push(error);
    }
  }
  try {
    // Assigned by the preparation attempt closure; flow analysis cannot see that.
    (reach as NativeCommandReach | null)?.close();
  } catch (error) {
    cleanup.push(error);
  }
  if (credits) {
    try {
      if (credits.parameters.allocated) credits.parameters.free(credits.parameters.allocated);
      if (retained) credits.metadata.free(retained);
      await credits.close();
    } catch (error) {
      cleanup.push(error);
    }
  }
  if (cleanup.length)
    throw new AggregateError(
      failure ? [failure.reason, ...cleanup] : cleanup,
      "Native command retirement failed",
      { cause: failure?.reason ?? cleanup[0] },
    );
  if (retryInvalidated !== null) return { retryInvalidated };
  if (failure) throw failure.reason;
  return result;
}
