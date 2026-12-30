/** The owner uses this factory; protocol fixtures may still inject an explicit executor. */
import type { PhysicalPlan } from "../ir/ir.js";
import type { Executor, PreparedPlan, ParameterValue, ExecuteRequest } from "./executor.js";
import type { Grant } from "../memory/governor.js";
import { bindParameters, checkParameterType } from "./parameters.js";
import { stackDepthError } from "../planning-error.js";
import { compilePlan, type CompileOptions } from "./plan.js";
import { QueryExecution } from "./run.js";

const SEQUENCE_FUNCTIONS: ReadonlySet<unknown> = new Set([
  "nextval",
  "setval",
  "currval",
  "lastval",
]);

type TypedView = ArrayBufferView & {
  readonly constructor: new (buffer: ArrayBufferLike, offset: number, length: number) => unknown;
  readonly length: number;
};

/**
 * A deep copy of a lowered plan with what `structuredClone` keeps for its shapes: plain objects
 * and arrays (own enumerable string keys, undefined values included), shared references and
 * cycles (one copy per source object), and typed arrays whose views over one buffer still share
 * one copied buffer at the same offsets. A shape it does not know (a class instance, a Map, a
 * Date) is copied by `structuredClone` itself. Also reports whether any node calls a sequence
 * function, so preparation walks the plan once.
 */
class PlanCopier {
  readonly #copies = new Map<object, unknown>();
  readonly #buffers = new Map<ArrayBufferLike, ArrayBufferLike>();
  usesSequences = false;

  copy(value: unknown): unknown {
    if (typeof value === "function") throw new TypeError("Physical plans cannot contain functions");
    if (typeof value !== "object" || value === null) return value;
    const done = this.#copies.get(value);
    if (done !== undefined) return done;
    if (Array.isArray(value)) {
      const out: unknown[] = new Array<unknown>(value.length);
      this.#copies.set(value, out);
      for (let i = 0; i < value.length; i++) {
        const item: unknown = value[i];
        out[i] =
          (typeof item === "object" && item !== null) || typeof item === "function"
            ? this.copy(item)
            : item;
      }
      return out;
    }
    if (ArrayBuffer.isView(value)) return this.#view(value);
    const proto: unknown = Object.getPrototypeOf(value);
    if (proto !== Object.prototype && proto !== null) {
      const out = structuredClone(value);
      this.#copies.set(value, out);
      return out;
    }
    const source = value as Record<string, unknown>;
    const out: Record<string, unknown> = {};
    this.#copies.set(value, out);
    for (const key in source) {
      if (!Object.prototype.hasOwnProperty.call(source, key)) continue;
      const item = source[key];
      const copied =
        (typeof item === "object" && item !== null) || typeof item === "function"
          ? this.copy(item)
          : item;
      if (key === "__proto__") {
        Object.defineProperty(out, key, {
          value: copied,
          writable: true,
          enumerable: true,
          configurable: true,
        });
      } else {
        out[key] = copied;
      }
    }
    if (source.op === "call" && SEQUENCE_FUNCTIONS.has(source.fn)) this.usesSequences = true;
    return out;
  }

  #view(view: ArrayBufferView): unknown {
    if (view instanceof DataView || !(view.buffer instanceof ArrayBuffer)) {
      const out = structuredClone(view);
      this.#copies.set(view, out);
      return out;
    }
    let buffer = this.#buffers.get(view.buffer);
    if (buffer === undefined) {
      buffer = view.buffer.slice(0);
      this.#buffers.set(view.buffer, buffer);
    }
    const typed = view as TypedView;
    const out = new typed.constructor(buffer, view.byteOffset, typed.length);
    this.#copies.set(view, out);
    return out;
  }
}

/** The plan's own copy, and whether any node calls nextval, setval, currval or lastval. */
export function copyPlan(source: PhysicalPlan): { plan: PhysicalPlan; usesSequences: boolean } {
  const copier = new PlanCopier();
  const plan = copier.copy(source) as PhysicalPlan;
  return { plan, usesSequences: copier.usesSequences };
}

export function createExecutor(options: CompileOptions = {}): Executor {
  /** One step of preparing: a plan too deep for the stack is PostgreSQL's 54001. */
  const within = <T>(step: () => T): T => {
    try {
      return step();
    } catch (error) {
      throw stackDepthError(error) ?? error;
    }
  };
  return {
    prepare(source: PhysicalPlan): PreparedPlan {
      // The caller may reuse/mutate its lowering result; the compiled recipe owns its snapshot.
      const { plan, usesSequences } = within(() => copyPlan(source));
      for (const type of plan.parameters) checkParameterType(type);
      const program = within(() => compilePlan(plan, options));
      return Object.freeze({
        plan,
        columns: plan.columns,
        kind: plan.root.op === "modify" ? ("modify" as const) : ("query" as const),
        usesSequences,
        bind: (values: readonly ParameterValue[], grant: Grant) =>
          bindParameters(plan, values, grant),
        execute: (request: ExecuteRequest) => new QueryExecution(plan, request, program),
      });
    },
  };
}
