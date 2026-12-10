/**
 * A sliced job (exec/slices.ts) owns what it holds across its yields: when a step it waits on
 * fails, or the run is aborted between resumptions, the job's own `finally` blocks still run, so
 * a charge or loan it took is given back. Before, a rejected wait left the generator suspended
 * and its cleanup never ran.
 */
import { describe, expect, it } from "vitest";
import { Slice, runSliced, type SlicedJob } from "./slices.js";

describe("runSliced", () => {
  it("runs the job's cleanup when a step it waits on is refused", async () => {
    let held = 0;
    function* job(): SlicedJob<void> {
      held++;
      try {
        yield Promise.reject(new RangeError("refused"));
        held += 10;
      } finally {
        held--;
      }
    }
    await expect(runSliced(job(), new Slice(Infinity), () => undefined)).rejects.toThrow("refused");
    expect(held).toBe(0);
  });

  it("lets the job handle a refused step and go on", async () => {
    function* job(): SlicedJob<string> {
      try {
        yield Promise.reject(new RangeError("refused"));
        return "unreached";
      } catch {
        yield Promise.resolve();
        return "recovered";
      }
    }
    await expect(runSliced(job(), new Slice(Infinity), () => undefined)).resolves.toBe("recovered");
  });

  it("checks for an abort before resuming a job with a refused step", async () => {
    let recovered = false;
    function* job(): SlicedJob<string> {
      try {
        yield Promise.reject(new RangeError("refused"));
        return "unreached";
      } catch {
        recovered = true;
        return "recovered";
      }
    }
    const abort = new Error("aborted");
    await expect(
      runSliced(job(), new Slice(Infinity), () => {
        throw abort;
      }),
    ).rejects.toBe(abort);
    expect(recovered).toBe(false);
  });

  it("runs the job's cleanup when the run is aborted between resumptions", async () => {
    let held = 0;
    function* job(): SlicedJob<void> {
      held++;
      try {
        yield Promise.resolve();
        yield Promise.resolve();
      } finally {
        held--;
      }
    }
    const abort = new Error("aborted");
    await expect(
      runSliced(job(), new Slice(Infinity), () => {
        throw abort;
      }),
    ).rejects.toBe(abort);
    expect(held).toBe(0);
  });
});
