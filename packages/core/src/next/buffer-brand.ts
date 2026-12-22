/**
 * Brand checks for buffers and views that a caller cannot spoof. A view's `buffer`, `byteOffset`
 * and `length` can be shadowed by own getters on the instance, and a buffer's `Symbol.toStringTag`
 * (or its prototype) can be replaced, so none of them says what memory a value really holds. The
 * intrinsic accessors captured here at module load read the internal slots instead
 * (`[[ViewedArrayBuffer]]`, `[[ArrayBufferData]]`), whatever the instance or its prototype claims,
 * and work on values from any realm.
 */

type Getter<T> = (this: unknown) => T;

function intrinsicGetter<T>(prototype: object | undefined, name: PropertyKey): Getter<T> | null {
  if (prototype === undefined) return null;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Captured accessor; callers pass the receiver with call().
  const read = Object.getOwnPropertyDescriptor(prototype, name)?.get;
  return read === undefined ? null : (read as Getter<T>);
}

const typedArrayPrototype = Object.getPrototypeOf(Uint8Array.prototype) as object;
const typedArrayBuffer = intrinsicGetter<ArrayBufferLike>(typedArrayPrototype, "buffer");
const typedArrayByteOffset = intrinsicGetter<number>(typedArrayPrototype, "byteOffset");
const typedArrayByteLength = intrinsicGetter<number>(typedArrayPrototype, "byteLength");
const typedArrayLength = intrinsicGetter<number>(typedArrayPrototype, "length");
const typedArrayToStringTag = intrinsicGetter<string>(typedArrayPrototype, Symbol.toStringTag);
const typedArraySet = (
  typedArrayPrototype as { set: (this: Uint8Array, source: ArrayLike<number>) => void }
).set;
const dataViewBuffer = intrinsicGetter<ArrayBufferLike>(DataView.prototype, "buffer");
const arrayBufferByteLength = intrinsicGetter<number>(ArrayBuffer.prototype, "byteLength");
const arrayBufferResizable = intrinsicGetter<boolean>(ArrayBuffer.prototype, "resizable");
const arrayBufferDetached = intrinsicGetter<boolean>(ArrayBuffer.prototype, "detached");
const sharedArrayBufferByteLength = intrinsicGetter<number>(
  typeof SharedArrayBuffer === "function" ? (SharedArrayBuffer.prototype as object) : undefined,
  "byteLength",
);

/** Calls an intrinsic accessor; `undefined` when `value` lacks the slot it reads (wrong brand). */
function read<T>(getter: Getter<T> | null, value: unknown): T | undefined {
  if (getter === null) return undefined;
  try {
    return getter.call(value);
  } catch {
    return undefined;
  }
}

/**
 * The host's own internal-slot brand checks, where it has them (Node, Deno and Bun:
 * `util.types`, reached through `process.getBuiltinModule`, so a browser bundle imports nothing).
 * They read the same slots as the intrinsic accessors, for values of any realm, but answer "no"
 * without throwing: an intrinsic accessor called on an ordinary object throws, and a throw costs
 * more than copying a small protocol message. Captured once at module load, like the accessors, so
 * a later change to `util.types` changes nothing here.
 */
interface HostBrandChecks {
  readonly isArrayBuffer: (value: unknown) => boolean;
  readonly isSharedArrayBuffer: (value: unknown) => boolean;
  readonly isAnyArrayBuffer: (value: unknown) => boolean;
}

function hostBrandChecks(): HostBrandChecks | null {
  try {
    const host = (
      globalThis as {
        process?: { getBuiltinModule?: (id: string) => unknown };
      }
    ).process;
    const getBuiltinModule = host?.getBuiltinModule;
    if (typeof getBuiltinModule !== "function") return null;
    const types = (getBuiltinModule.call(host, "node:util") as { types?: unknown } | undefined)
      ?.types as Partial<Record<keyof HostBrandChecks, unknown>> | undefined;
    const isArrayBuffer = types?.isArrayBuffer;
    const isSharedArrayBuffer = types?.isSharedArrayBuffer;
    const isAnyArrayBuffer = types?.isAnyArrayBuffer;
    if (
      typeof isArrayBuffer !== "function" ||
      typeof isSharedArrayBuffer !== "function" ||
      typeof isAnyArrayBuffer !== "function"
    )
      return null;
    const checks: HostBrandChecks = {
      isArrayBuffer: (value) => isArrayBuffer.call(types, value) === true,
      isSharedArrayBuffer: (value) => isSharedArrayBuffer.call(types, value) === true,
      isAnyArrayBuffer: (value) => isAnyArrayBuffer.call(types, value) === true,
    };
    // Trust them only if they agree with the intrinsic accessors on every kind of value they will
    // be asked about: a shimmed or partial `util` falls back to the accessors.
    const plain = new ArrayBuffer(1);
    const shared = typeof SharedArrayBuffer === "function" ? new SharedArrayBuffer(1) : null;
    const disguised = Object.setPrototypeOf(new ArrayBuffer(1), Object.prototype) as object;
    const agrees =
      checks.isArrayBuffer(plain) &&
      checks.isAnyArrayBuffer(plain) &&
      !checks.isSharedArrayBuffer(plain) &&
      checks.isArrayBuffer(disguised) &&
      !checks.isArrayBuffer({}) &&
      !checks.isAnyArrayBuffer({ length: 1 }) &&
      !checks.isSharedArrayBuffer({}) &&
      !checks.isAnyArrayBuffer(new Uint8Array(1)) &&
      (shared === null ||
        (checks.isSharedArrayBuffer(shared) &&
          checks.isAnyArrayBuffer(shared) &&
          !checks.isArrayBuffer(shared)));
    return agrees ? checks : null;
  } catch {
    return null;
  }
}

const host = hostBrandChecks();

/** Whether `value` is a (non-shared) `ArrayBuffer` of any realm, by its internal slots. */
export function isArrayBufferBrand(value: unknown): value is ArrayBuffer {
  if (typeof value !== "object" || value === null) return false;
  if (host !== null) return host.isArrayBuffer(value);
  // `ArrayBuffer.prototype.byteLength` throws on anything but a non-shared ArrayBuffer (a
  // SharedArrayBuffer included) and returns 0 for a detached one.
  return read(arrayBufferByteLength, value) !== undefined;
}

/**
 * Whether `value` is a `SharedArrayBuffer` of any realm, by its internal slots: a replaced
 * `Symbol.toStringTag` or prototype does not hide it.
 */
export function isSharedArrayBufferBrand(value: unknown): boolean {
  if (typeof value !== "object" || value === null) return false;
  if (host !== null) return host.isSharedArrayBuffer(value);
  if (sharedArrayBufferByteLength !== null)
    return read(sharedArrayBufferByteLength, value) !== undefined;
  // No `SharedArrayBuffer` constructor in this context (a page that is not cross-origin
  // isolated): fall back to the tag, which is all a value made elsewhere can be told by here.
  return Object.prototype.toString.call(value) === "[object SharedArrayBuffer]";
}

/**
 * Whether the host answers the brand checks without throwing (`util.types`): then
 * `isAnyArrayBufferBrand` costs no exception for an ordinary object.
 */
export const hostBrandChecksAvailable: boolean = host !== null;

/** Whether `value` is an `ArrayBuffer` or a `SharedArrayBuffer` of any realm, by internal slots. */
export function isAnyArrayBufferBrand(value: unknown): boolean {
  if (typeof value !== "object" || value === null) return false;
  if (host !== null) return host.isAnyArrayBuffer(value);
  return isArrayBufferBrand(value) || isSharedArrayBufferBrand(value);
}

/**
 * The buffer a typed array or `DataView` really views (its `[[ViewedArrayBuffer]]`), whatever its
 * own `buffer` property says; `undefined` when `value` is not a view.
 */
export function viewedBuffer(value: unknown): ArrayBufferLike | undefined {
  if (!ArrayBuffer.isView(value)) return undefined;
  return read(typedArrayBuffer, value) ?? read(dataViewBuffer, value);
}

/** Whether `value` is a typed array or `DataView` over a `SharedArrayBuffer`. */
export function isSharedView(value: unknown): boolean {
  const buffer = viewedBuffer(value);
  // A view's buffer is either kind of buffer: if it is not a non-shared ArrayBuffer, it is shared.
  return buffer !== undefined && !isArrayBufferBrand(buffer);
}

/** Whether `value` is shared memory: a `SharedArrayBuffer` or a view of one. */
export function isSharedMemory(value: unknown): boolean {
  return isSharedArrayBufferBrand(value) || isSharedView(value);
}

/** A typed array's intrinsic geometry, read from its internal slots (not its own properties). */
export function typedArrayGeometry(
  value: ArrayBufferView,
): { byteOffset: number; byteLength: number; length: number } | undefined {
  const byteOffset = read(typedArrayByteOffset, value);
  const byteLength = read(typedArrayByteLength, value);
  const length = read(typedArrayLength, value);
  if (byteOffset === undefined || byteLength === undefined || length === undefined)
    return undefined;
  return { byteOffset, byteLength, length };
}

/** Whether `value` is a `Uint8Array` of any realm, by its internal `[[TypedArrayName]]` slot. */
export function isUint8ArrayBrand(value: unknown): value is Uint8Array {
  return ArrayBuffer.isView(value) && read(typedArrayToStringTag, value) === "Uint8Array";
}

/**
 * Copies a `Uint8Array` of any realm into a fresh local `Uint8Array` using only internal slots
 * (never reading own `length`, `buffer`, `byteOffset`, `Symbol.iterator` or `@@species`).
 * Throws `TypeError` if `value` is not a `Uint8Array`, or if its buffer is detached or shrunk
 * out of bounds (where `byteLength` reads as `0` and must never masquerade as empty bytes).
 * Callers must refuse shared buffers first (`isSharedView`).
 */
export function copyUint8Array(value: Uint8Array): Uint8Array {
  const byteLength = read(typedArrayByteLength, value);
  if (byteLength === undefined || read(typedArrayToStringTag, value) !== "Uint8Array") {
    throw new TypeError("Value is not a Uint8Array");
  }
  const copy = new Uint8Array(byteLength);
  // SetTypedArrayFromTypedArray validates `value` (throwing TypeError if detached or out-of-bounds
  // over a shrunk ResizableArrayBuffer) and copies purely from internal slots across any realm.
  typedArraySet.call(copy, value);
  return copy;
}

/** An `ArrayBuffer`'s intrinsic `byteLength`, `resizable` and `detached` (false when unsupported). */
export function arrayBufferState(
  value: ArrayBuffer,
): { byteLength: number; resizable: boolean; detached: boolean } | undefined {
  const byteLength = read(arrayBufferByteLength, value);
  if (byteLength === undefined) return undefined;
  return {
    byteLength,
    resizable: read(arrayBufferResizable, value) === true,
    detached: read(arrayBufferDetached, value) === true,
  };
}
