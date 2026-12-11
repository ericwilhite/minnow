/**
 * Shared drop-in `SimDisk` for honest-flush crash tests (extracted from
 * write/crash-sweep.test-support.ts). Keeps `current`, `durable`, `pending`, `steps`, and
 * `powerLoss()` bit-for-bit identical to `SimDisk` while avoiding full-file copies on in-place
 * writes, pure appends, flushes, and `powerLoss()`.
 */
import { SimDisk, SimFile, SimulatedCrash, type SimDiskOptions } from "./sim-disk.js";

type SimFileState = SimDisk["files"] extends Map<string, infer S> ? S : never;
type SimOp = SimFileState["pending"][number];

/** mulberry32, stream-identical to storage/sim-disk.ts `generator`. */
function simGenerator(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = state;
    mixed = Math.imul(mixed ^ (mixed >>> 15), mixed | 1);
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61);
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4_294_967_296;
  };
}

class FastSimFile extends SimFile {
  override write(buffer: Uint8Array, options: { at: number }): number {
    // Once crashed (during recovery/verify), powerLoss will not run again so avoid cloning `buffer`.
    if (this.disk.crashes > 0) {
      if (this.dead) return super.write(buffer, options);
      this.disk.step(this.state, { kind: "write", at: options.at, bytes: buffer });
      return buffer.length;
    }
    return super.write(buffer, options);
  }
}

export interface PreCrashFileSnapshot {
  readonly name: string;
  readonly durable: Uint8Array;
  readonly pending: readonly SimOp[];
}

export interface PreCrashSnapshot {
  readonly epoch: number;
  readonly steps: number;
  readonly files: readonly PreCrashFileSnapshot[];
}

/**
 * Honest-flush `SimDisk` that avoids copying whole files (such as the 1.47 MiB `space-meta`
 * journal or a 35 MiB `data` file) on every in-place write, append, flush, and `powerLoss()`.
 * Supports both static `crashAtStep` values and dynamic getters/mutations on `options`.
 */
export class FastSimDisk extends SimDisk {
  readonly #options: SimDiskOptions;
  readonly #random: () => number;
  readonly #durableCap = new WeakMap<SimFileState, Uint8Array>();
  readonly #frozenDurable = new WeakMap<SimFileState, Uint8Array>();
  readonly #onStep: ((step: number, disk: FastSimDisk) => void) | undefined;
  #armedLocal = true;

  constructor(
    options: SimDiskOptions & { readonly onStep?: (step: number, disk: FastSimDisk) => void } = {},
  ) {
    if (options.flush === "lying") {
      throw new Error("FastSimDisk supports honest-flush sweeps only");
    }
    // Do not read `options.crashAtStep` during construction: callers may provide a getter that
    // references the constructed `FastSimDisk` instance (e.g. `disk.steps`).
    super({
      ...(options.seed === undefined ? {} : { seed: options.seed }),
      ...(options.busyName === undefined ? {} : { busyName: options.busyName }),
    });
    this.#options = options;
    this.#onStep = options.onStep;
    this.#random = simGenerator(options.seed ?? 1);
  }

  /**
   * Captures the exact pre-crash disk state (`durable` + `pending` per file, `epoch`, `steps`)
   * needed to materialize `powerLoss()` for any seed. `durable` buffers are frozen lazily per
   * flush so steps between flushes share the same immutable bytes.
   */
  snapshotPreCrash(): PreCrashSnapshot {
    const files: PreCrashFileSnapshot[] = [];
    for (const [name, state] of this.files) {
      let frozen = this.#frozenDurable.get(state);
      if (frozen === undefined) {
        frozen = state.durable.slice();
        this.#frozenDurable.set(state, frozen);
      }
      files.push({ name, durable: frozen, pending: state.pending.slice() });
    }
    return { epoch: this.epoch, steps: this.steps, files };
  }

  /**
   * Reconstructs a `FastSimDisk` at a captured pre-crash step and resolves `powerLoss()` with
   * `seed`, producing the exact post-crash disk state of crashing live at that step.
   */
  static crashedFrom(snapshot: PreCrashSnapshot, seed: number): FastSimDisk {
    const disk = new FastSimDisk({ seed });
    disk.epoch = snapshot.epoch;
    disk.steps = snapshot.steps;
    for (const file of snapshot.files) {
      disk.files.set(file.name, {
        current: file.durable,
        durable: file.durable,
        pending: file.pending.slice(),
        append: null,
        appendEnd: 0,
        queued: [],
        handles: new Set(),
      });
    }
    disk.powerLoss();
    return disk;
  }

  /**
   * Seeds an already-flushed file image into a fresh disk without going through `write`+`flush`
   * copies, reserving `spareBytes` of trailing append capacity so initial appends do not copy.
   */
  seedFile(name: string, bytes: Uint8Array, spareBytes = 0): void {
    const cap = new Uint8Array(Math.max(bytes.length + spareBytes, bytes.length));
    cap.set(bytes);
    const view = cap.subarray(0, bytes.length);
    this.files.set(name, {
      current: view,
      durable: view,
      pending: [],
      append: cap,
      appendEnd: bytes.length,
      queued: [],
      handles: new Set(),
    });
  }

  override open(name: string, exclusive: boolean): SimFile {
    const base = super.open(name, exclusive);
    const fast = new FastSimFile(this, base.state, exclusive);
    base.state.handles.delete(base);
    base.state.handles.add(fast);
    return fast;
  }

  override powerLoss(): void {
    if (this.crashes > 0) {
      throw new Error("FastSimDisk supports at most one powerLoss()");
    }
    this.#armedLocal = false;
    this.crashes += 1;
    const random = this.#random;
    for (const state of this.files.values()) {
      state.append = null;
      state.appendEnd = 0;
      let image = state.durable;
      let cap = this.#durableCap.get(state) ?? null;
      if (cap !== null && (cap.buffer !== image.buffer || image.byteOffset !== 0)) cap = null;
      const ensureCap = (needed: number): Uint8Array => {
        if (cap?.buffer !== image.buffer || image.byteOffset !== 0 || needed > cap.length) {
          const nextCap = Math.max(needed, 4096, image.length * 2);
          const next = new Uint8Array(nextCap);
          next.set(image);
          cap = next;
          image = next.subarray(0, image.length);
        }
        return cap;
      };
      const applyInPlace = (op: SimOp) => {
        if (op.kind === "truncate") {
          const curLen = image.length;
          if (op.size > curLen) {
            const buf = ensureCap(op.size);
            buf.fill(0, curLen, op.size);
            image = buf.subarray(0, op.size);
          } else {
            image = image.subarray(0, op.size);
          }
          return;
        }
        const end = op.at + op.bytes.length;
        const curLen = image.length;
        const nextLen = Math.max(end, curLen);
        const buf = ensureCap(nextLen);
        if (op.at > curLen) buf.fill(0, curLen, op.at);
        buf.set(op.bytes, op.at);
        image = buf.subarray(0, nextLen);
      };
      const applyTornInPlace = (op: Extract<SimOp, { kind: "write" }>) => {
        const len = op.bytes.length;
        const end = op.at + len;
        const curLen = image.length;
        const nextLen = Math.max(end, curLen);
        const buf = ensureCap(nextLen);
        if (end > curLen) buf.fill(0, curLen, end);
        const sectors = Math.ceil(len / 512);
        const torn = Math.floor(random() * sectors);
        for (let sector = 0; sector < sectors; sector++) {
          const start = sector * 512;
          const sectorEnd = Math.min(len, start + 512);
          if (sector === torn) {
            const cut = start + Math.floor(random() * (sectorEnd - start));
            buf.set(op.bytes.subarray(start, cut), op.at + start);
          } else if (random() < 0.5) {
            buf.set(op.bytes.subarray(start, sectorEnd), op.at + start);
          }
        }
        image = buf.subarray(0, nextLen);
      };
      // Honest-flush mode never populates `state.queued`.
      for (const op of state.pending) {
        const outcome = random();
        if (op.kind === "truncate") {
          if (outcome < 0.5) applyInPlace(op);
        } else if (outcome < 2 / 3) {
          if (outcome < 1 / 3) applyInPlace(op);
          else applyTornInPlace(op);
        }
      }
      state.durable = image;
      state.current = image;
      if (cap !== null && cap.buffer === image.buffer && image.byteOffset === 0) {
        state.append = cap;
        state.appendEnd = image.length;
      }
      this.#durableCap.delete(state);
      state.pending = [];
      state.queued = [];
      for (const handle of state.handles) handle.dead = true;
      state.handles.clear();
    }
  }

  override step(state: SimFileState, operation: SimOp | null): void {
    const step = this.steps++;
    if (operation !== null) {
      const postCrash = this.crashes > 0;
      if (operation.kind === "write") {
        const end = operation.at + operation.bytes.length;
        const curLen = state.current.length;
        const nextLen = Math.max(end, curLen);
        let buf = state.append;
        const sharesDurable = !postCrash && state.current.buffer === state.durable.buffer;
        // Sharing the buffer with `durable` is safe for pure appends past `curLen` (bytes inside
        // `[0, durable.length)` are never modified), matching SimDisk's append-only copy-on-write.
        const canAppendInPlace =
          sharesDurable &&
          operation.at >= curLen &&
          buf?.buffer === state.current.buffer &&
          state.current.byteOffset === 0 &&
          state.appendEnd === curLen &&
          end <= buf.length;
        if (
          !canAppendInPlace &&
          (sharesDurable ||
            buf?.buffer !== state.current.buffer ||
            state.current.byteOffset !== 0 ||
            end > buf.length)
        ) {
          const cap = Math.max(nextLen, 4096, curLen * 2);
          buf = new Uint8Array(cap);
          buf.set(state.current);
          state.append = buf;
        }
        if (buf === null) throw new Error("Missing backing buffer");
        if (operation.at > curLen) buf.fill(0, curLen, operation.at);
        buf.set(operation.bytes, operation.at);
        state.current = buf.subarray(0, nextLen);
        state.appendEnd = nextLen;
      } else {
        const size = operation.size;
        const curLen = state.current.length;
        let buf = state.append;
        if (
          (!postCrash && state.current.buffer === state.durable.buffer) ||
          buf?.buffer !== state.current.buffer ||
          state.current.byteOffset !== 0 ||
          size > buf.length
        ) {
          const cap = Math.max(size, 4096);
          buf = new Uint8Array(cap);
          buf.set(state.current.subarray(0, Math.min(size, curLen)));
          state.append = buf;
        } else if (size > curLen) {
          buf.fill(0, curLen, size);
        }
        state.current = buf.subarray(0, size);
        state.appendEnd = size;
      }
      if (!postCrash) state.pending.push(operation);
    }
    this.#onStep?.(step, this);
    if (this.#armedLocal && step === this.#options.crashAtStep) {
      this.#options.onCrash?.();
      this.powerLoss();
      throw new SimulatedCrash();
    }
  }

  override flushFile(state: SimFileState): void {
    this.step(state, null);
    if (this.crashes > 0) {
      state.durable = state.current;
      state.pending = [];
      return;
    }
    if (state.pending.length === 0) return;
    this.#frozenDurable.delete(state);
    // Pure appends that stayed on `durable`'s buffer never touched bytes `< durable.length`.
    if (state.durable.buffer === state.current.buffer) {
      state.durable = state.current;
      state.pending = [];
      return;
    }
    let dBuf = state.durable;
    let dCap = this.#durableCap.get(state) ?? null;
    for (const op of state.pending) {
      if (op.kind === "write") {
        const end = op.at + op.bytes.length;
        const dLen = dBuf.length;
        const nextLen = Math.max(end, dLen);
        if (
          dCap?.buffer !== dBuf.buffer ||
          dBuf.byteOffset !== 0 ||
          dBuf.buffer === state.current.buffer ||
          end > dCap.length
        ) {
          const cap = Math.max(nextLen, 4096, dLen * 2);
          dCap = new Uint8Array(cap);
          dCap.set(dBuf);
          this.#durableCap.set(state, dCap);
        }
        if (op.at > dLen) dCap.fill(0, dLen, op.at);
        dCap.set(op.bytes, op.at);
        dBuf = dCap.subarray(0, nextLen);
      } else {
        const size = op.size;
        const dLen = dBuf.length;
        if (
          dCap?.buffer !== dBuf.buffer ||
          dBuf.byteOffset !== 0 ||
          dBuf.buffer === state.current.buffer ||
          size > dCap.length
        ) {
          const cap = Math.max(size, 4096);
          dCap = new Uint8Array(cap);
          dCap.set(dBuf.subarray(0, Math.min(size, dLen)));
          this.#durableCap.set(state, dCap);
        } else if (size > dLen) {
          dCap.fill(0, dLen, size);
        }
        dBuf = dCap.subarray(0, size);
      }
    }
    state.durable = dBuf;
    state.pending = [];
  }
}
