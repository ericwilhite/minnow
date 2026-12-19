/**
 * `structuredClone(value, { transfer })` for the protocol's own message shapes, without the
 * runtime's serializer: a plain walk over primitives, dense arrays, plain objects, dates,
 * `ArrayBuffer`s and typed arrays. In Node a point read's two clones were a third of its time;
 * this walk is 2.5-3x faster on the same messages, and a small typed array (every result frame's)
 * is copied element-wise instead of through a fresh `ArrayBuffer`.
 *
 * The result is what `structuredClone` gives for these shapes:
 * - Every object, array and buffer is new; property order, `undefined` values and shared
 *   references (two views of one buffer, one object reached twice, cycles) are kept.
 * - A buffer in `transfer` is moved: the copy owns its memory and the original is detached, as
 *   `postMessage` leaves it. Every other buffer is copied.
 * - Typed arrays come back as their intrinsic type (a Node `Buffer` as a `Uint8Array`).
 * - Own enumerable string keys are copied, getters run once; symbol keys and non-enumerable
 *   properties are not copied. An own `"__proto__"` key stays an own property of the copy.
 *
 * Known differences, none reachable from a protocol message:
 * - An array's non-index properties are not copied (finding them would cost a key list per
 *   array).
 * - A `Proxy` of a plain object or array is copied through its traps like the target it wraps,
 *   where `structuredClone` refuses every proxy with `DataCloneError` (a revoked proxy throws
 *   `TypeError` here). A proxy cannot be told apart from its target without a host API.
 *
 * Anything else — a class instance, a `Map`, an `Error`, a `DataView`, a sparse array, a
 * resizable buffer, a transfer list it cannot honour — falls back to `structuredClone` for
 * the whole value, which copies, refuses or throws exactly as it always has. The walk detaches
 * nothing, so the fallback always sees the value untouched; only a getter on a plain object runs
 * twice when the walk passed it before falling back.
 *
 * One deliberate difference: a `SharedArrayBuffer`, or a view of one, anywhere in the value is
 * refused with `TypeError` (the owner protocol has no shared memory: protocol.ts). `structuredClone`
 * would keep sharing its memory, so a request "copied" from the caller's input would still change
 * when the caller wrote to it, after the call returned and in a resend after a reconnect. Live
 * parameters refuse it the same way (live-params.ts). The walk refuses before it detaches
 * anything; a value that falls back is checked on its clone (the clone has no getters to run).
 */

type Target = Record<string, unknown> | unknown[];
type View = ArrayBufferView & { readonly length: number };
type ViewConstructor = new (buffer: ArrayBuffer, byteOffset: number, length: number) => View;

const VIEWS = new Map<string, ViewConstructor>(
  (
    [
      Int8Array,
      Uint8Array,
      Uint8ClampedArray,
      Int16Array,
      Uint16Array,
      Int32Array,
      Uint32Array,
      Float32Array,
      Float64Array,
      BigInt64Array,
      BigUint64Array,
    ] as unknown as ViewConstructor[]
  ).map((ctor) => [ctor.name, ctor]),
);

/** `%TypedArray%.prototype[@@toStringTag]`: the intrinsic name, whatever the subclass. */
const typedArrayTag = Object.getOwnPropertyDescriptor(
  Object.getPrototypeOf(Uint8Array.prototype) as object,
  Symbol.toStringTag,
);

function typedArrayName(view: object): string {
  return (typedArrayTag?.get?.call(view) as string | undefined) ?? "";
}

/** `ArrayBuffer.prototype.transfer` (ES2024): moves the memory and detaches the original. */
const canTransfer =
  typeof (ArrayBuffer.prototype as { transfer?: unknown }).transfer === "function";

function transferBuffer(buffer: ArrayBuffer): ArrayBuffer {
  return (buffer as ArrayBuffer & { transfer(): ArrayBuffer }).transfer();
}

/** The refusal of shared memory anywhere in a protocol value (see the module comment). */
export function sharedMemoryRefusal(): TypeError {
  return new TypeError("The owner protocol does not accept SharedArrayBuffer values");
}

/** Whether `buffer` is a `SharedArrayBuffer` (of any realm). */
function isShared(buffer: unknown): boolean {
  return (
    typeof buffer === "object" &&
    buffer !== null &&
    Object.prototype.toString.call(buffer) === "[object SharedArrayBuffer]"
  );
}

/**
 * Throws `sharedMemoryRefusal()` if `value` is a `SharedArrayBuffer` or a view of one. For input
 * the client reads and repacks before `localClone` sees it (a columnar write's validity mask), so
 * it is refused as every other capture path refuses it, not silently copied.
 */
export function refuseSharedView(value: unknown): void {
  if (isShared(value) || (ArrayBuffer.isView(value) && isShared(value.buffer)))
    throw sharedMemoryRefusal();
}

/** Throws `sharedMemoryRefusal()` if a structured-clone result reaches shared memory. */
function refuseSharedIn(root: unknown): void {
  if (typeof SharedArrayBuffer === "undefined") return;
  const seen = new Set<object>();
  const stack: unknown[] = [root];
  while (stack.length > 0) {
    const value = stack.pop();
    if (typeof value !== "object" || value === null || seen.has(value)) continue;
    seen.add(value);
    if (isShared(value)) throw sharedMemoryRefusal();
    if (ArrayBuffer.isView(value)) {
      if (isShared(value.buffer)) throw sharedMemoryRefusal();
      continue;
    }
    if (value instanceof Map) {
      for (const [key, item] of value) stack.push(key, item);
      continue;
    }
    if (value instanceof Set) {
      for (const item of value) stack.push(item);
      continue;
    }
    // A clone's objects and arrays have only own data properties: reading them runs nothing.
    for (const key of Object.keys(value)) stack.push((value as Record<string, unknown>)[key]);
    if ("cause" in value) stack.push((value as { cause?: unknown }).cause);
  }
}

/** Thrown inside the walk to fall back to `structuredClone`; never escapes. One instance. */
const BAIL = new Error("localClone: left to structuredClone");

/** A buffer, or a view of one, that moves: made over the moved memory once the walk succeeded. */
class Moving {
  /** Where the made object goes (its first place holds this placeholder meanwhile). */
  readonly places: Array<readonly [Target, string | number]> = [];
  made: unknown;
  constructor(
    readonly source: ArrayBuffer,
    /** null: the buffer itself. */
    readonly ctor: ViewConstructor | null,
    readonly byteOffset: number,
    readonly length: number,
  ) {}
}

/** A plain, fixed-length, attached `ArrayBuffer`: anything else is left to `structuredClone`
 * (a detached one throws `DataCloneError` there). */
function plainBuffer(buffer: unknown): buffer is ArrayBuffer {
  return (
    buffer instanceof ArrayBuffer &&
    Object.getPrototypeOf(buffer) === ArrayBuffer.prototype &&
    (buffer as { resizable?: boolean }).resizable !== true &&
    (buffer as { detached?: boolean }).detached !== true
  );
}

/** Sets an own data property: plain assignment to `"__proto__"` would set the prototype. */
function put(target: Target, key: string | number, value: unknown): void {
  if (key === "__proto__")
    Object.defineProperty(target, key, {
      value,
      writable: true,
      enumerable: true,
      configurable: true,
    });
  else (target as Record<string | number, unknown>)[key] = value;
}

class Walk {
  readonly #seen = new Map<object, unknown>();
  /** Copies of buffers not moving, by original. */
  readonly #buffers = new Map<ArrayBuffer, ArrayBuffer | View>();
  readonly #moving: ReadonlySet<ArrayBuffer>;
  readonly pending: Moving[] = [];
  constructor(moving: ReadonlySet<ArrayBuffer>) {
    this.#moving = moving;
  }

  value(value: unknown, target: Target, key: string | number): unknown {
    if (typeof value !== "object" || value === null) {
      if (typeof value === "function" || typeof value === "symbol") throw BAIL;
      return value;
    }
    const seen = this.#seen.get(value);
    if (seen !== undefined) {
      if (seen instanceof Moving) seen.places.push([target, key]);
      return seen;
    }
    const proto: unknown = Object.getPrototypeOf(value);
    if (proto === Array.prototype) return this.#array(value as unknown[]);
    if (proto === Object.prototype || proto === null)
      return this.#object(value as Record<string, unknown>);
    if (ArrayBuffer.isView(value)) return this.#view(value as View, target, key);
    if (proto === Date.prototype) {
      const copy = new Date((value as Date).getTime());
      this.#seen.set(value, copy);
      return copy;
    }
    if (proto === ArrayBuffer.prototype) return this.#buffer(value as ArrayBuffer, target, key);
    if (isShared(value)) throw sharedMemoryRefusal();
    throw BAIL;
  }

  #array(source: unknown[]): unknown[] {
    const length = source.length;
    const copy = new Array<unknown>(length);
    this.#seen.set(source, copy);
    for (let i = 0; i < length; i++) {
      const item = source[i];
      const t = typeof item;
      if (t === "number" || t === "string" || t === "boolean" || item === null) {
        copy[i] = item;
        continue;
      }
      if (item === undefined && !(i in source)) throw BAIL;
      copy[i] = this.value(item, copy, i);
    }
    return copy;
  }

  #object(source: Record<string, unknown>): Record<string, unknown> {
    const copy: Record<string, unknown> = {};
    this.#seen.set(source, copy);
    for (const key of Object.keys(source)) put(copy, key, this.value(source[key], copy, key));
    return copy;
  }

  #move(source: object, moving: Moving, target: Target, key: string | number): Moving {
    moving.places.push([target, key]);
    this.#seen.set(source, moving);
    this.pending.push(moving);
    return moving;
  }

  /** The copy of a buffer not moving: an ArrayBuffer, or a whole-buffer view made over one. */
  #copied(buffer: ArrayBuffer): ArrayBuffer {
    const copy = this.#buffers.get(buffer);
    if (copy !== undefined) return ArrayBuffer.isView(copy) ? (copy.buffer as ArrayBuffer) : copy;
    const made = buffer.slice(0);
    this.#buffers.set(buffer, made);
    return made;
  }

  #buffer(source: ArrayBuffer, target: Target, key: string | number): unknown {
    if (!plainBuffer(source)) throw BAIL;
    if (this.#moving.has(source))
      return this.#move(source, new Moving(source, null, 0, 0), target, key);
    const copy = this.#copied(source);
    this.#seen.set(source, copy);
    return copy;
  }

  #view(source: View, target: Target, key: string | number): unknown {
    // DataView and Float16Array have no entry: structuredClone takes them.
    const ctor = VIEWS.get(typedArrayName(source));
    const buffer = source.buffer;
    if (isShared(buffer)) throw sharedMemoryRefusal();
    if (ctor === undefined || !plainBuffer(buffer)) throw BAIL;
    let copy: View;
    if (this.#moving.has(buffer)) {
      const moving = new Moving(buffer, ctor, source.byteOffset, source.length);
      return this.#move(source, moving, target, key);
    } else if (
      source.byteOffset === 0 &&
      source.byteLength === buffer.byteLength &&
      !this.#buffers.has(buffer)
    ) {
      // A view of its whole buffer (every result frame's): copied element-wise, far cheaper than
      // copying the buffer and viewing it again. A later view of the same buffer views this copy.
      copy = new (ctor as unknown as new (source: View) => View)(source);
      this.#buffers.set(buffer, copy);
    } else copy = new ctor(this.#copied(buffer), source.byteOffset, source.length);
    this.#seen.set(source, copy);
    return copy;
  }
}

function fallback<T>(value: T, transfer: readonly Transferable[] | undefined): T {
  const copy =
    transfer === undefined || transfer.length === 0
      ? structuredClone(value)
      : structuredClone(value, { transfer: [...transfer] });
  refuseSharedIn(copy);
  return copy;
}

const NOTHING_MOVES: ReadonlySet<ArrayBuffer> = new Set();

/** `structuredClone(value, { transfer })`, faster for the protocol's message shapes. */
export function localClone<T>(value: T, transfer?: readonly Transferable[]): T {
  let moving = NOTHING_MOVES;
  if (transfer !== undefined && transfer.length > 0) {
    if (!canTransfer) return fallback(value, transfer);
    const listed = new Set<ArrayBuffer>();
    for (const item of transfer) {
      // A port, or a detached, duplicate, shared or resizable buffer: structuredClone moves,
      // refuses or throws as it should.
      if (!plainBuffer(item) || listed.has(item)) return fallback(value, transfer);
      listed.add(item);
    }
    moving = listed;
  }
  const walk = new Walk(moving);
  const root: unknown[] = [undefined];
  let copy: unknown;
  try {
    copy = walk.value(value, root, 0);
  } catch (error) {
    if (error === BAIL) return fallback(value, transfer);
    throw error;
  }
  if (moving.size === 0) return copy as T;
  // Nothing was detached until here. Every listed buffer moves now, referenced or not, as
  // postMessage moves it; then the views over each are made over its moved memory.
  const moved = new Map<ArrayBuffer, ArrayBuffer>();
  for (const buffer of moving) moved.set(buffer, transferBuffer(buffer));
  for (const pending of walk.pending) {
    const buffer = moved.get(pending.source) ?? pending.source;
    pending.made =
      pending.ctor === null ? buffer : new pending.ctor(buffer, pending.byteOffset, pending.length);
    for (const [target, key] of pending.places) put(target, key, pending.made);
  }
  return (copy instanceof Moving ? copy.made : copy) as T;
}
