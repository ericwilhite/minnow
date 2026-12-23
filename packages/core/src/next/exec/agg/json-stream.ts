/**
 * One transition's output text: a bounded buffer that lives as long as the transition and is
 * reused by every group. A value that never leaves the buffer is read straight from it; only a
 * longer one opens a spill log, and only then.
 *
 * `write` is the ordinary path, one value at a time without a Promise. `run` drives a resumable
 * kernel for the values that path refuses: generators yield before the charged slack is exhausted.
 */
import type { SpillService } from "../../spill/contract.js";
import type { SpillIo } from "../spill-pool.js";
import { Slice, type SlicedJob } from "../slices.js";
import { afterYield, yieldTask } from "../pipeline.js";
import { JsonOutput } from "../kernels/json-output.js";
import { NO_ROOM, type JsonPart } from "../kernels/json-parts.js";
import { EMPTY_BLOB, JSON_LOG_BYTES, JsonBlobs, type JsonBlob } from "./json-blobs.js";
export const JSON_FRAGMENT = 65536;
const SLACK = 8192;
/** Its buffer, and the room its log needs when a value outgrows the buffer. */
export const JSON_STREAM_BYTES = JSON_FRAGMENT + SLACK + JSON_LOG_BYTES;
/** Values, or bytes, written between two looks at the clock. */
const STRIDE_VALUES = 64;
const STRIDE_BYTES = 16384;
class FragmentSlice extends Slice {
  pending: (() => boolean) | null = null;
  override due(): boolean {
    return this.pending?.() === true || super.due();
  }
}
export class JsonStream extends JsonOutput {
  readonly #buffer: Uint8Array;
  /** The buffer without its slack: `write` never enters that. */
  readonly #fragment: Uint8Array;
  #filled = 0;
  #blob: JsonBlob = EMPTY_BLOB;
  #log: JsonBlobs | null = null;
  /** What the pool still holds for a log. */
  #reserved = JSON_LOG_BYTES;
  #steps = 0;
  #looked = 0;
  #closed = false;
  constructor(
    readonly io: SpillIo,
    readonly spill: SpillService,
    readonly clockSlice: Slice,
    readonly check: () => void,
    readonly checkLength?: (length: number) => void,
  ) {
    const slice = new FragmentSlice(clockSlice.ms, clockSlice.clock);
    super(null, slice);
    slice.pending = () => this.pending;
    if (!io.pool.allocate(JSON_STREAM_BYTES)) throw new Error("JSON stream was not admitted");
    this.#buffer = new Uint8Array(JSON_FRAGMENT + SLACK);
    this.#fragment = this.#buffer.subarray(0, JSON_FRAGMENT);
  }
  get pending(): boolean {
    return this.#filled >= JSON_FRAGMENT;
  }
  /** Bytes of the value still in the buffer: all of it until the first flush. */
  get filled(): number {
    return this.#filled;
  }
  /** The buffer `advance` commits to. */
  get fragment(): Uint8Array {
    return this.#fragment;
  }
  /** The value's bytes while none has left the buffer, else null. Valid until the next write. */
  get resident(): Uint8Array | null {
    return this.#blob.pages === 0 ? this.#buffer.subarray(0, this.#filled) : null;
  }
  /** Commits text written at `filled` up to `end`, a position in `fragment`. */
  advance(end: number): void {
    this.position += end - this.#filled;
    this.#filled = end;
    this.checkLength?.(this.position);
  }
  /** Takes back what was written since `filled` was `mark`, with no flush in between. */
  rewind(mark: number): void {
    this.position -= this.#filled - mark;
    this.#filled = mark;
  }
  /** Writes one value if the fragment has room for all of it; a refusal writes nothing. */
  write(part: JsonPart, row: number): number {
    if (this.#filled >= JSON_FRAGMENT) return NO_ROOM;
    const end = part.write(row, this.#fragment, this.#filled);
    if (end >= 0) this.advance(end);
    return end;
  }
  /** Whether a loop of `write`s must stop for the event loop. The clock is read once a stride. */
  due(): boolean {
    if (++this.#steps < STRIDE_VALUES && this.position - this.#looked < STRIDE_BYTES) return false;
    this.#steps = 0;
    this.#looked = this.position;
    return this.clockSlice.due();
  }
  override put(byte: number): void {
    this.checkLength?.(this.position + 1);
    if (this.#filled >= this.#buffer.length)
      throw new Error("JSON serializer exceeded its yield bound");
    this.#buffer[this.#filled++] = byte;
    this.position++;
  }
  override *copy(bytes: Uint8Array): SlicedJob<void> {
    for (let at = 0; at < bytes.length;) {
      const n = Math.min(bytes.length - at, JSON_FRAGMENT - this.#filled);
      if (n > 0) {
        this.checkLength?.(this.position + n);
        this.#buffer.set(bytes.subarray(at, at + n), this.#filled);
        at += n;
        this.#filled += n;
        this.position += n;
      }
      if (this.#filled >= JSON_FRAGMENT || this.slice.due()) yield;
    }
  }
  /** The log takes over the room this stream holds for it. */
  #open(): JsonBlobs {
    return (this.#log ??= this.io.pool.withStep(() => {
      this.io.pool.free(this.#reserved);
      this.#reserved = 0;
      return new JsonBlobs(this.io, this.spill);
    }));
  }
  async flush(): Promise<void> {
    this.check();
    if (this.#filled === 0) return;
    this.#blob = await this.#open().append(this.#blob, this.#buffer.subarray(0, this.#filled));
    this.#filled = 0;
    this.check();
  }
  async run<T>(job: SlicedJob<T>): Promise<T> {
    let complete = false;
    try {
      for (;;) {
        this.check();
        const next = job.next();
        if (next.done) {
          complete = true;
          return next.value;
        }
        if (this.#filled >= JSON_FRAGMENT) await this.flush();
        if (next.value !== undefined) await next.value;
        else if (this.clockSlice.due()) {
          await yieldTask();
          afterYield(this.clockSlice.clock);
        }
      }
    } finally {
      if (!complete) job.return(undefined as T);
    }
  }
  /** Moves the value to the log, whatever its length; the stream is ready for the next one. */
  async finish(): Promise<JsonBlob> {
    await this.flush();
    const blob = this.#blob.pages === 0 ? this.#blob : await this.#open().seal(this.#blob);
    this.clear();
    return blob;
  }
  /** A value `finish` returned, since the last `restart`. */
  read(blob: JsonBlob, visit: (bytes: Uint8Array) => Promise<void>): Promise<void> {
    return blob.pages === 0 ? Promise.resolve() : this.#open().read(blob, visit);
  }
  /** Drops the value being written; earlier blobs stay readable. */
  clear(): void {
    this.#blob = EMPTY_BLOB;
    this.#filled = 0;
    this.position = 0;
    this.#looked = 0;
  }
  /** Starts the next group: its log's files go, its buffer stays. Returns the bytes spilled. */
  restart(): number | Promise<number> {
    this.clear();
    const log = this.#log;
    if (log === null) return 0;
    this.#log = null;
    return log.close().then(() => {
      // The room `JsonBlobs` has just given back.
      if (!this.io.pool.allocate(JSON_LOG_BYTES)) throw new Error("JSON stream was not admitted");
      this.#reserved = JSON_LOG_BYTES;
      return log.files.written;
    });
  }
  async close(): Promise<number> {
    if (this.#closed) return 0;
    this.#closed = true;
    const log = this.#log;
    this.io.pool.free(JSON_FRAGMENT + SLACK + this.#reserved);
    this.#reserved = 0;
    if (log === null) return 0;
    await log.close();
    return log.files.written;
  }
}
