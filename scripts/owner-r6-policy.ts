/** Quiet-host admission: contaminated measurements are retained as raw evidence, never reported. */
import { maxBaselineLoad1ForCpus, maxLoad1ForCpus } from "./lib/r6-acceptance.mts";

export { maxBaselineLoad1ForCpus, maxLoad1ForCpus };

export class QuietHost {
  readonly samples: Array<{ at: string; load: readonly number[] }> = [];
  readonly maxLoad1: number;
  readonly maxBaselineLoad1: number;
  constructor(readonly cpus = 1) {
    this.maxLoad1 = maxLoad1ForCpus(cpus);
    this.maxBaselineLoad1 = maxBaselineLoad1ForCpus(cpus);
  }
  observe(load: readonly number[]): void {
    this.samples.push({ at: new Date().toISOString(), load: [...load] });
  }
  assertBaselineQuiet(load: readonly number[]): void {
    const load1 = load[0];
    if (
      load1 === undefined ||
      !Number.isFinite(load1) ||
      load1 < 0 ||
      load1 > this.maxBaselineLoad1
    )
      throw new Error(
        `R6 report refused: baseline load1 must be <= ${String(this.maxBaselineLoad1)} (cpus=${String(this.cpus)})`,
      );
  }
  assertQuiet(): void {
    if (
      this.samples.length === 0 ||
      this.samples.some(
        ({ load }) =>
          !Number.isFinite(load[0]) || (load[0] ?? -1) < 0 || (load[0] ?? Infinity) > this.maxLoad1,
      )
    )
      throw new Error(
        `R6 report refused: load1 must stay <= ${String(this.maxLoad1)} throughout measurement (cpus=${String(this.cpus)})`,
      );
  }
}
