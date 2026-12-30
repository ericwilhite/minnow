/** Immutable body preparation and private scratch schemas. Synthetic schemas never enter
 * MCAT/WAL, and their IDs cannot be used by the native accepted-row continuation. */
import type { CatalogView } from "../access/catalog.js";
import type { TriggerBody } from "../access/trigger-def.js";
import type { PhysicalPlan } from "../ir/ir.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { Batch, FlatVector } from "../vector/vector.js";
import type { SnapshotImpl } from "../write/view.js";
import { BodyRowsProgram, bodyRowsTuning, type BodyRowsRequest } from "./body-rows.js";
import {
  NativeInputProgram,
  nativeInputProgramBytes,
  NATIVE_INPUT_HANDLE_BYTES,
} from "./native-input.js";
import { mergeClauses } from "./native-merge.js";
import type { RegistryImageTable } from "./registry-images.js";
export interface NativeBodyPlan {
  readonly body: TriggerBody | null;
  readonly plan: PhysicalPlan;
}
export interface NativeBodyProgram extends NativeBodyPlan {
  readonly schema: RegistryImageTable;
  readonly input: NativeInputProgram;
}
export function nativeBodyProgramMinimumBytes(plans: readonly NativeBodyPlan[]): number {
  // Inputs are fully spooled and retired before any row/body/RI writer runs.
  // Only one compiled producer overlaps the retained immutable plans and schemas.
  let bytes = 4096,
    working = 0;
  for (const { plan } of plans) {
    bytes +=
      1024 +
      256 * (plan.root.op === "modify" ? plan.root.input.output.length : 0) +
      NATIVE_INPUT_HANDLE_BYTES;
    working = Math.max(working, nativeInputProgramBytes(plan) - NATIVE_INPUT_HANDLE_BYTES);
  }
  bytes += working;
  if (!Number.isSafeInteger(bytes)) throw new RangeError("Native body programs too large");
  return bytes;
}
export class NativeBodyPrograms {
  #programs: NativeBodyProgram[] = [];
  /** Bodies whose rows need no query; null for one that does. */
  readonly #rows = new Map<NativeBodyProgram, BodyRowsProgram | null>();
  /** Theirs is the memory of the one compiled query: `rows` ends them before a query runs. */
  readonly #rowMemory: ByteCharge;
  #charge: ByteCharge | null;
  readonly #bytes: number;
  constructor(
    readonly catalog: CatalogView,
    plans: readonly NativeBodyPlan[],
    charge: ByteCharge,
  ) {
    this.#bytes =
      4096 +
      plans.reduce(
        (n, { plan }) =>
          n + 1024 + 256 * (plan.root.op === "modify" ? plan.root.input.output.length : 0),
        0,
      );
    if (!charge.allocate(this.#bytes)) throw new RangeError("Native body schemas must be admitted");
    this.#charge = charge;
    const most =
      nativeBodyProgramMinimumBytes(plans) - this.#bytes - NATIVE_INPUT_HANDLE_BYTES * plans.length;
    let used = 0;
    this.#rowMemory = {
      allocate: (bytes) => {
        if (used + bytes > most || !charge.allocate(bytes)) return false;
        used += bytes;
        return true;
      },
      free: (bytes) => {
        used -= bytes;
        charge.free(bytes);
      },
    };
    try {
      let id = Number.MAX_SAFE_INTEGER;
      for (const entry of plans) {
        const root = entry.plan.root;
        if (
          root.op !== "modify" ||
          !(["insert", "update", "delete"].includes(root.kind) || mergeClauses(entry.plan)) ||
          root.onConflict ||
          root.returning ||
          entry.plan.columns.length
        )
          throw new TypeError("Invalid native body modification");
        if (
          entry.body &&
          (entry.body.targetTableId !== root.tableId || entry.body.kind !== root.kind)
        )
          throw new TypeError("Invalid native body definition");
        if (
          !root.uniqueTargets &&
          root.kind === "update" &&
          (root.input.op !== "project" || root.input.exprs[0]?.op !== "column")
        )
          throw new TypeError("Native body update needs pre-assignment locator");
        while (catalog.table(id) || this.#programs.some((p) => p.schema.id === id)) id--;
        const schema: RegistryImageTable = {
          id: id--,
          schemaVersion: 0,
          columns: root.input.output.map((c, i) => ({ id: i + 1, type: c.type })),
        };
        const input = new NativeInputProgram(entry.plan, charge, true);
        this.#programs.push({ ...entry, schema, input });
      }
    } catch (error) {
      // No program can be executing during preparation; close returns its charge synchronously
      // before the first await (NativeInputProgram.close has no active producer here).
      for (const p of this.#programs) void p.input.close();
      this.#programs = [];
      this.#charge = null;
      charge.free(this.#bytes);
      throw error;
    }
  }
  table(id: number): RegistryImageTable | undefined {
    return this.catalog.table(id) ?? this.#programs.find((p) => p.schema.id === id)?.schema;
  }
  get(plan: PhysicalPlan, body: TriggerBody | null): NativeBodyProgram {
    if (!this.#charge) throw new TypeError("Native body programs closed");
    const p = this.#programs.find((p) => p.plan === plan && p.body === body);
    if (!p) throw new TypeError("Foreign native body program");
    return p;
  }
  /** The plan of a body this command can run; null for any other. */
  planOf(body: TriggerBody): PhysicalPlan | null {
    return this.#programs.find((p) => p.body === body)?.plan ?? null;
  }
  /** The rows of a body's query for one firing, or null where only the query can tell. */
  async rows(
    program: NativeBodyProgram,
    values: readonly FlatVector[],
    view: SnapshotImpl,
    request: BodyRowsRequest,
  ): Promise<readonly Batch[] | null> {
    const { body, plan } = program;
    if (body === null || !bodyRowsTuning.enabled) return null;
    let rows = this.#rows.get(program);
    if (rows === undefined) {
      const compile = () => BodyRowsProgram.compile(body, plan, view, this.#rowMemory, request);
      rows = compile();
      if (rows === null && this.#closeRows()) rows = compile();
      this.#rows.set(program, rows);
    }
    const batches = rows === null ? null : await rows.rows(values, view);
    if (batches === null) this.#closeRows();
    return batches;
  }
  /** Whether there were any to close. */
  #closeRows(): boolean {
    let closed = false;
    for (const [program, rows] of this.#rows) {
      if (rows === null) continue;
      rows.close();
      this.#rows.delete(program);
      closed = true;
    }
    return closed;
  }
  async close(): Promise<void> {
    this.#closeRows();
    for (const p of this.#programs) await p.input.close();
    this.#programs = [];
    if (this.#charge) {
      this.#charge.free(this.#bytes);
      this.#charge = null;
    }
  }
}
