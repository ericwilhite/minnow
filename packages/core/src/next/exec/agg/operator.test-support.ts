import type { AggregateCall } from "../../ir/ir.js";
import type { ByteCharge } from "../../vector/varlen.js";
import type { Batch } from "../../vector/vector.js";
import { I32, UNCHARGED, col, decimal, decimals, numbers } from "../kernels/test-support.js";
import { OutputArena } from "../kernels/vectors.js";
import type { Operator, PushResult } from "../pipeline.js";
import { AggregateOperator, type AggregateOptions } from "./aggregate.js";

const D = decimal(null, null);

/** A charge that counts what is held and its peak, optionally refusing allocations. */
export function counting(refuse: (bytes: number) => boolean = () => false): ByteCharge & {
  held: number;
  peak: number;
} {
  const charge = {
    held: 0,
    peak: 0,
    allocate(bytes: number) {
      if (refuse(bytes)) return false;
      charge.held += bytes;
      charge.peak = Math.max(charge.peak, charge.held);
      return true;
    },
    free(bytes: number) {
      charge.held -= bytes;
    },
  };
  return charge;
}

export const sinkOf = (push: (batch: Batch) => PushResult): Operator => ({
  push,
  ready: () => Promise.resolve(),
  finish: () => undefined,
  abort: () => undefined,
});

export function avgOperator(
  charge: ByteCharge,
  sink: Operator,
  options?: AggregateOptions,
): AggregateOperator {
  const avg: AggregateCall = {
    fn: "avg",
    type: D,
    args: [col(1, D)],
    distinct: false,
    filter: null,
    orderBy: [],
  };
  return new AggregateOperator(
    {
      id: 1,
      op: "aggregate",
      output: [],
      input: { id: 0, op: "values", output: [], rows: [] },
      groupBy: [0],
      groupingSets: null,
      aggregates: [avg],
    },
    { arena: new OutputArena(UNCHARGED, 2048), input: [I32, D], params: { slots: [] } },
    charge,
    sink,
    options,
  );
}

/** 2,048 groups, each averaging `x`, in 16 input batches of 128 rows. */
export function feed(operator: AggregateOperator, x: bigint, groups = 2048): void {
  for (let from = 0; from < groups; from += 128)
    operator.push({
      length: 128,
      selection: null,
      columns: [
        numbers(
          I32,
          Array.from({ length: 128 }, (_, i) => from + i),
        ),
        decimals(
          D,
          Array.from({ length: 128 }, () => [x, 0] as const),
          "wide",
          0,
        ),
      ],
    });
}
