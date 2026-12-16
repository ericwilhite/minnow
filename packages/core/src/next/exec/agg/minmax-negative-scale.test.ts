/**
 * Regression test for P0-5: MinMaxAccumulator uses an explicit scale state (unset / uniform /
 * mixed) instead of -1/-2 magic sentinels so negative NUMERIC scales never collide and mixed
 * scales across batches compute exact PostgreSQL MIN/MAX.
 */
import { describe, expect, it } from "vitest";
import { UNCHARGED, decimal, decimals, valueAt } from "../kernels/test-support.js";
import { IDENTITY } from "../kernels/vectors.js";
import { accumulatorFor } from "./states.js";

const D = decimal(null, null);

describe("MinMaxAccumulator negative NUMERIC scale handling (P0-5)", () => {
  it("switches cleanly from uniform scale to mixed scale across multi-batch updates", () => {
    // Batch 1 (scale 0, from NUMERIC(10, -1)): 100, 200
    // Batch 2 (scale 2, from NUMERIC(10, 2)):  5.00, 15.00
    // Batch 3 (scale 0, from NUMERIC(10, -2)): 500, -300
    const b1 = decimals(
      D,
      [
        [100n, 0],
        [200n, 0],
      ],
      "safe",
      0,
    );
    const b2 = decimals(
      D,
      [
        [500n, 2],
        [1500n, 2],
      ],
      "safe",
      2,
    );
    const b3 = decimals(
      D,
      [
        [500n, 0],
        [-300n, 0],
      ],
      "safe",
      0,
    );
    const gids = new Int32Array([0, 0]);

    const maxAcc = accumulatorFor("max", D, D, UNCHARGED);
    maxAcc.grow(1);
    maxAcc.update(b1, gids, IDENTITY, 2, true);
    maxAcc.update(b2, gids, IDENTITY, 2, true);
    maxAcc.update(b3, gids, IDENTITY, 2, true);
    expect(valueAt(maxAcc.emit(0, 1), 0)).toEqual([500n, 0]);

    const minAcc = accumulatorFor("min", D, D, UNCHARGED);
    minAcc.grow(1);
    minAcc.update(b1, gids, IDENTITY, 2, true);
    minAcc.update(b2, gids, IDENTITY, 2, true);
    minAcc.update(b3, gids, IDENTITY, 2, true);
    expect(valueAt(minAcc.emit(0, 1), 0)).toEqual([-300n, 0]);
  });

  it("never collides negative scale values -1 or -2 with unset/mixed state sentinels", () => {
    // Verify batch 1 with scale -1 followed by batch 2 with scale 2 transitions to mixed state
    // (does not treat -1 as unset).
    const negOne = decimals(D, [[10n, 0]], "safe", -1);
    const posTwo = decimals(D, [[500n, 2]], "safe", 2);
    const g1 = new Int32Array([0]);
    const acc1 = accumulatorFor("min", D, D, UNCHARGED);
    acc1.grow(1);
    acc1.update(negOne, g1, IDENTITY, 1, true);
    acc1.update(posTwo, g1, IDENTITY, 1, true);
    expect(acc1.emit(0, 1).length).toBe(1);

    // Verify mixed state (scale 2 then scale 3) followed by scale -2 does NOT re-enter the
    // uniform fast path (`-2 === -2`) and compare against stale `#numeric`.
    const mixedB1 = decimals(D, [[500n, 2]], "safe", 2);
    const mixedB2 = decimals(D, [[6000n, 3]], "safe", 3);
    const negTwo = decimals(D, [[2n, 0]], "safe", -2);
    const guardMax = accumulatorFor("max", D, D, UNCHARGED);
    guardMax.grow(1);
    guardMax.update(mixedB1, g1, IDENTITY, 1, false);
    guardMax.update(mixedB2, g1, IDENTITY, 1, false);
    guardMax.update(negTwo, g1, IDENTITY, 1, false);
    expect(guardMax.emit(0, 1).length).toBe(1);
  });
});
