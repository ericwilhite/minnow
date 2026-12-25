/** Charged encoded payload stays owned until extent append settlement, then boundary publication. */
import type { MaybePromise } from "../access/key-index.js";
import type { RunRef } from "../format/manifest.js";
import type { ExtentBuilder, ExtentWriter } from "../storage/extents.js";
import { RunBuilder, runRef, type RunSummary } from "./runs.js";

/**
 * Bounded encoded payload; append settlement is the storage contract's consumption point. A
 * builder with a split bound (`RunBuilder` `splitBytes`) yields several runs: each is sealed into
 * an extent of its own as its cut is reached, and every piece after the first continues the
 * first's sorted run (`RunRef.continues`, as a merge's output pieces do).
 */
export class RunSink {
  #target: ExtentBuilder | null = null;
  #written = 0;
  readonly #pieces: RunRef[] = [];
  constructor(
    readonly builder: RunBuilder,
    readonly writer: ExtentWriter,
    readonly estimate: number,
    /** Owns each finished run's boundary keys through publication (success, abort, retry). */
    readonly outputs: RunSummary[],
  ) {}

  get needsDrain(): boolean {
    return this.builder.hasPendingBloom;
  }

  drain(force = false, check?: () => void): MaybePromise<void> {
    if (this.builder.hasPendingBloom)
      return this.builder.drainBloom(check).then(() => this.drain(force, check));
    if (this.builder.cutPending) return this.#drainCuts();
    const bytes = this.builder.queuedBytes;
    if (bytes === 0 || (!force && bytes < 256 * 1024)) return;
    return this.#append(this.builder.takeParts());
  }

  #append(parts: Uint8Array[]): MaybePromise<void> {
    if (parts.length === 0) return;
    let bytes = 0;
    for (const part of parts) bytes += part.length;
    const target = (this.#target ??= this.writer.open(
      Math.max(this.estimate - this.#written, bytes),
    ));
    const missing = target.length + bytes - target.capacity;
    if (missing > 0) target.extend(Math.max(missing, 256 * 1024));
    this.#written += bytes;
    return target.append(parts).then(() => {
      for (const part of parts) this.builder.releasePart(part);
    });
  }

  /** Appends and seals every run the builder has cut, then appends what follows the last cut. */
  async #drainCuts(): Promise<void> {
    for (;;) {
      await this.#append(this.builder.takeParts());
      const cut = this.builder.takeCut();
      if (cut === undefined) return;
      this.outputs.push(cut);
      await this.#seal(cut);
    }
  }

  async #seal(summary: RunSummary): Promise<void> {
    const target = this.#target;
    this.#target = null;
    const sealed = await target?.seal();
    if (sealed === undefined || sealed === null) return;
    const piece = runRef(summary, sealed.blobs);
    this.#pieces.push(this.#pieces.length === 0 ? piece : { ...piece, continues: true });
  }

  /** The runs written, in key order (empty when the builder held no entry). */
  async finish(check?: () => void): Promise<RunRef[]> {
    // Finished first, then drained: the cut runs are sealed in order, then the last one's parts.
    const summary = await this.builder.finishAsync(check);
    if (summary !== null) this.outputs.push(summary);
    await this.drain(true, check);
    if (summary !== null) await this.#seal(summary);
    return this.#pieces;
  }
}
