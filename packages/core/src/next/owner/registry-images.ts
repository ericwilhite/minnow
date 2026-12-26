/** Root-owned immutable OLD/NEW images. Directory records and fragmented scalar payloads
 * outlive queue packets; only one projected, charged image lease may be live at a time. */
import { ownedController, withLinkedSignal } from "../signals.js";
import type { ColumnDef } from "../access/catalog.js";
import type { MaybePromise } from "../access/key-index.js";
import {
  ROW_IMAGE_UNREAD,
  type RowBindingLease,
  type RowBindingProjection,
  type RowImageLease,
  type RowImageRef,
} from "../access/statement-command.js";
import { SpillCorruptionError } from "../spill/contract.js";
import { layoutOf, samePhysicalType } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { Batch, Vector } from "../vector/vector.js";
import { flatOf, isValidSlot, slotIndex } from "../exec/kernels/vectors.js";
import type { RegistryDirectory } from "./registry-directory.js";
import type { RegistryFragments } from "./registry-fragments.js";
import {
  loadRegistryScalar,
  registryScalarBytes,
  bindingCopyBytes,
  registryScalarVarlenBytes,
  registryScalarStoreBytes,
  registryScalarWorkspaceBytes,
  storeRegistryScalar,
} from "./registry-scalar.js";

export const REGISTRY_IMAGE_BYTES = 2048;
const IMAGE = 1,
  SCALAR = 2;
const IMAGE_SIDES = ["old", "new"] as const;
export interface ImageCaptureContext {
  readonly charge: ByteCharge;
  prepare(bytes: number, signal: AbortSignal): MaybePromise<void>;
}
export interface ImageSource {
  readonly batch: Batch;
  readonly row: number;
}
export interface RegistryImageLink {
  readonly image: RowImageRef;
  readonly side: "old" | "new";
  readonly columnId: number;
}
export interface RegistryImagePatch {
  readonly columnId: number;
  readonly value: Vector | RegistryImageLink | null;
}
export interface NativeImageShape {
  readonly tableId: number;
  readonly hasOld: boolean;
  readonly hasNew: boolean;
}
/** Scratch input schemas use the same typed scalar format without entering the catalog. */
export interface RegistryImageTable {
  readonly id: number;
  readonly schemaVersion: number;
  readonly columns: ReadonlyArray<Pick<ColumnDef, "id" | "type">>;
}
export interface RegistryImageScope {
  readonly rootId: number;
  readonly catalog: { table(id: number): RegistryImageTable | undefined };
  readonly directory: RegistryDirectory;
  readonly fragments: RegistryFragments;
  readonly charge: ByteCharge;
  readonly signal: AbortSignal;
  /** Root progress envelope, never independent governor admission. Invoked with no lease.
   * append sources are ordinary root scratch: its producer prepays capture scratch in the
   * same protected step, never holding a producer progress loan across this callback. */
  prepare(bytes: number, signal: AbortSignal): MaybePromise<void>;
  checkpoint(): MaybePromise<void>;
}
const viewOf = (bytes: Uint8Array) =>
  new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
const NOOP = (): void => undefined;
function state(): never {
  throw new TypeError("Invalid or retired native row image");
}
function corrupt(): never {
  throw new SpillCorruptionError("Invalid native row image record");
}
function nextId(value: number): number {
  if (!Number.isSafeInteger(value + 1)) throw new RangeError("Native image ID space exhausted");
  return value + 1;
}

export class RegistryImages {
  readonly #stop = ownedController();
  #signal: AbortSignal | null = null;
  #header: Uint8Array | null = null;
  #headerView: DataView | null = null;
  #scalar: Uint8Array | null = null;
  #scalarView: DataView | null = null;
  #nextImage = 0;
  #nextScalar = 0;
  #transient: {
    readonly id: number;
    readonly tableId: number;
    readonly old: readonly Vector[] | null;
    readonly next: readonly Vector[] | null;
    readonly widths: readonly number[];
  } | null = null;
  #cacheTargetId = 0;
  #cached: {
    readonly id: number;
    readonly tableId: number;
    readonly old: readonly Vector[] | null;
    readonly next: readonly Vector[] | null;
    readonly widths: readonly number[];
    readonly bytes: number;
  } | null = null;
  #pending: Promise<unknown> | null = null;
  #lease: Promise<void> | null = null;
  #closed = false;
  #closing: Promise<void> | null = null;
  #failure: { reason: unknown } | null = null;
  #scope: RegistryImageScope | null;
  private get scope(): RegistryImageScope {
    return this.#scope ?? state();
  }
  constructor(scope: RegistryImageScope) {
    this.#scope = scope;
    scope.signal.throwIfAborted();
    if (!Number.isSafeInteger(scope.rootId) || scope.rootId < 1) state();
    if (!scope.charge.allocate(REGISTRY_IMAGE_BYTES))
      throw new RangeError("Image metadata must be admitted");
    try {
      this.#signal = AbortSignal.any([scope.signal, this.#stop.signal]);
      this.#header = new Uint8Array(128);
      this.#headerView = viewOf(this.#header);
      this.#scalar = new Uint8Array(128);
      this.#scalarView = viewOf(this.#scalar);
    } catch (error) {
      this.#header = this.#scalar = null;
      this.#headerView = this.#scalarView = null;
      this.#transient = null;
      this.#cacheTargetId = 0;
      this.#clearCached();
      this.#signal = null;
      scope.charge.free(REGISTRY_IMAGE_BYTES);
      throw error;
    }
  }
  #check(signal?: AbortSignal): void {
    this.#signal?.throwIfAborted();
    signal?.throwIfAborted();
    if (this.#closed) state();
    if (this.#failure) throw this.#failure.reason;
  }
  #work<T>(run: () => Promise<T>): Promise<T> {
    this.#check();
    if (this.#pending || this.#lease) state();
    const work = run().catch((reason: unknown) => {
      this.#failure = { reason };
      throw reason;
    });
    const pending = work.finally(() => {
      if (this.#pending === pending) this.#pending = null;
    });
    this.#pending = pending;
    return pending;
  }
  async #get(kind: number, id: number, into: Uint8Array): Promise<void> {
    if (!Number.isSafeInteger(id) || id < 1 || !(await this.scope.directory.get(kind, id, into)))
      corrupt();
    this.#check();
  }
  /**
   * Registers a single-use in-memory 1-row image for a terminal leaf body (no triggers, FKs,
   * generated columns, or unique checks on the target). Caller retains the underlying vectors
   * until `readRowImages` releases its lease (or `clearTransient` is called).
   */
  appendTransient(
    tableId: number,
    old: readonly Vector[] | null,
    next: readonly Vector[] | null,
  ): RowImageRef {
    this.#check();
    if (this.#pending || this.#lease || this.#transient !== null) state();
    const table = this.scope.catalog.table(tableId);
    if (!table || (!old && !next)) state();
    const widths = new Array<number>(table.columns.length).fill(0);
    if (next !== null) {
      if (next.length !== table.columns.length) state();
      for (let c = 0; c < table.columns.length; c++) {
        const col = table.columns[c];
        const vec = next[c];
        if (!col || vec?.length !== 1 || !samePhysicalType(vec.type, col.type)) state();
        if (layoutOf(col.type) === "varlen" && isValidSlot(vec, 0)) {
          const flat = flatOf(vec);
          const slot = slotIndex(vec, 0);
          if (flat.data.layout === "varlen") {
            widths[c] = Math.max(
              0,
              (flat.data.offsets[slot + 1] ?? 0) - (flat.data.offsets[slot] ?? 0),
            );
          }
        }
      }
    }
    if (old !== null) {
      if (old.length !== table.columns.length) state();
      for (let c = 0; c < table.columns.length; c++) {
        const col = table.columns[c];
        const vec = old[c];
        if (!col || vec?.length !== 1 || !samePhysicalType(vec.type, col.type)) state();
      }
    }
    const id = (this.#nextImage = nextId(this.#nextImage));
    this.#transient = { id, tableId: table.id, old, next, widths };
    return { spoolId: this.scope.rootId, row: id };
  }
  clearTransient(ref: RowImageRef | null): void {
    if (ref !== null && this.#transient?.id === ref.row) this.#transient = null;
  }
  async append(
    tableId: number,
    old: ImageSource | null,
    next: ImageSource | null,
    capture?: ImageCaptureContext,
  ): Promise<RowImageRef> {
    return this.#work(async () => {
      const table = this.scope.catalog.table(tableId),
        header = this.#header,
        scalar = this.#scalar;
      if (!table || !header || !scalar || (!old && !next)) state();
      let captureBytes = 0;
      for (const source of [old, next])
        if (source) {
          if (
            !Number.isInteger(source.row) ||
            source.row < 0 ||
            source.row >= source.batch.length ||
            source.batch.columns.length !== table.columns.length
          )
            state();
          for (const [position, column] of table.columns.entries()) {
            const vector = source.batch.columns[position];
            if (
              !vector ||
              vector.length < source.batch.length ||
              !samePhysicalType(vector.type, column.type)
            )
              state();
            captureBytes = Math.max(captureBytes, registryScalarStoreBytes(vector, source.row));
          }
        }
      if (captureBytes > 0) {
        await (capture ?? this.scope).prepare(captureBytes, this.#signal ?? state());
        this.#check();
      }
      const heads = [0, 0];
      for (const [side, source] of [old, next].entries()) {
        if (!source) continue;
        if (
          !Number.isInteger(source.row) ||
          source.row < 0 ||
          source.row >= source.batch.length ||
          source.batch.columns.length !== table.columns.length
        )
          state();
        for (let position = table.columns.length - 1; position >= 0; position--) {
          const column = table.columns[position],
            vector = source.batch.columns[position];
          if (
            !column ||
            !vector ||
            vector.length < source.batch.length ||
            !samePhysicalType(vector.type, column.type)
          )
            state();
          const cp = this.scope.checkpoint();
          if (cp instanceof Promise) await cp;
          this.#check();
          const id = (this.#nextScalar = nextId(this.#nextScalar)),
            view = this.#scalarView ?? viewOf(scalar);
          scalar.fill(0);
          view.setFloat64(0, heads[side] ?? 0, true);
          view.setFloat64(8, column.id, true);
          await storeRegistryScalar(
            scalar,
            vector,
            source.row,
            this.scope.fragments,
            capture?.charge ?? this.scope.charge,
          );
          this.#check();
          await this.scope.directory.put(SCALAR, id, scalar);
          this.#check();
          heads[side] = id;
        }
      }
      const id = (this.#nextImage = nextId(this.#nextImage)),
        view = this.#headerView ?? viewOf(header);
      header.fill(0);
      view.setFloat64(0, heads[0] ?? 0, true);
      view.setFloat64(8, heads[1] ?? 0, true);
      view.setFloat64(16, table.id, true);
      view.setFloat64(24, table.schemaVersion, true);
      view.setUint8(32, old ? 1 : 0);
      view.setUint8(33, next ? 1 : 0);
      view.setUint32(36, table.columns.length, true);
      await this.scope.directory.put(IMAGE, id, header);
      this.#check();
      return { spoolId: this.scope.rootId, row: id };
    });
  }
  /** Derive immutable UPDATE images by copying scalar descriptors, never OLD payloads.
   * Changes are root-owned values (not an image lease), or explicit SQL NULL. The
   * unchanged fragmented payloads remain shared until root close. A second derivation
   * can replace generated placeholders after BEFORE without changing canonical OLD. */
  derive(
    ref: RowImageRef,
    source: "old" | "new",
    changes: readonly RegistryImagePatch[],
    signal: AbortSignal,
  ): Promise<RowImageRef> {
    this.#check(signal);
    this.#origin(ref);
    return this.#work(async () => {
      const { table, oldHead, nextHead } = await this.#info(ref, signal),
        header = this.#header ?? state(),
        scalar = this.#scalar ?? state();
      if (!IMAGE_SIDES.includes(source)) state();
      let cursor = source === "old" ? oldHead : nextHead,
        capture = 0;
      if (!cursor) state();
      for (const [i, change] of changes.entries()) {
        const column = table.columns.find((candidate) => candidate.id === change.columnId);
        if (!column || changes.some((other, k) => k < i && other.columnId === column.id)) state();
        if (change.value && "form" in change.value) {
          if (change.value.length !== 1 || !samePhysicalType(column.type, change.value.type))
            state();
          capture = Math.max(capture, registryScalarStoreBytes(change.value, 0));
        } else if (change.value) {
          this.#origin(change.value.image);
          if (!IMAGE_SIDES.includes(change.value.side)) state();
          const link = change.value,
            linked = await this.#info(link.image, signal),
            sourceColumn = linked.table.columns.find((candidate) => candidate.id === link.columnId);
          if (!sourceColumn || !samePhysicalType(sourceColumn.type, column.type)) state();
        }
      }
      if (capture > 0) {
        await this.scope.prepare(capture, signal);
        this.#check(signal);
      }
      let first = 0,
        previous = 0;
      for (const column of table.columns) {
        await this.scope.checkpoint();
        this.#check(signal);
        await this.#get(SCALAR, cursor, scalar);
        this.#check(signal);
        const view = viewOf(scalar),
          next = view.getFloat64(0, true),
          change = changes.find((entry) => entry.columnId === column.id);
        if (view.getFloat64(8, true) !== column.id) corrupt();
        if (change) {
          if (change.value && !("form" in change.value)) {
            await this.#copyLink(change.value, signal);
          } else if (change.value) {
            await storeRegistryScalar(
              scalar,
              change.value,
              0,
              this.scope.fragments,
              this.scope.charge,
            );
            this.#check(signal);
          } else {
            const layout = view.getUint8(23);
            scalar.fill(0, 16);
            view.setUint8(23, layout);
          }
        }
        const id = (this.#nextScalar = nextId(this.#nextScalar));
        view.setFloat64(0, 0, true);
        view.setFloat64(8, column.id, true);
        await this.scope.directory.put(SCALAR, id, scalar);
        this.#check(signal);
        if (previous) {
          await this.#get(SCALAR, previous, scalar);
          viewOf(scalar).setFloat64(0, id, true);
          await this.scope.directory.put(SCALAR, previous, scalar);
          this.#check(signal);
        } else first = id;
        previous = id;
        cursor = next;
      }
      if (cursor !== 0) corrupt();
      const id = (this.#nextImage = nextId(this.#nextImage)),
        view = this.#headerView ?? viewOf(header);
      header.fill(0);
      view.setFloat64(0, oldHead, true);
      view.setFloat64(8, first, true);
      view.setFloat64(16, table.id, true);
      view.setFloat64(24, table.schemaVersion, true);
      view.setUint8(32, oldHead > 0 ? 1 : 0);
      view.setUint8(33, 1);
      view.setUint32(36, table.columns.length, true);
      await this.scope.directory.put(IMAGE, id, header);
      this.#check(signal);
      return { spoolId: this.scope.rootId, row: id };
    });
  }
  /** Project complete immutable OLD/NEW rows from typed registry input columns.
   * Only scalar descriptors are copied; large payload fragments remain root-owned.
   * Synthetic input schemas can never become accepted images without this real-table projection. */
  compose(
    tableId: number,
    old: readonly RegistryImageLink[] | null,
    next: readonly RegistryImageLink[] | null,
    signal: AbortSignal,
  ): Promise<RowImageRef> {
    this.#check(signal);
    return this.#work(async () => {
      const table = this.scope.catalog.table(tableId);
      if (!table || (!old && !next)) state();
      const heads = [0, 0],
        scalar = this.#scalar ?? state();
      for (const [side, links] of [old, next].entries()) {
        if (!links) continue;
        if (links.length !== table.columns.length) state();
        let previous = 0;
        for (const [position, column] of table.columns.entries()) {
          this.#check(signal);
          const link = links[position];
          if (!link) state();
          this.#origin(link.image);
          if (!IMAGE_SIDES.includes(link.side)) state();
          const source = await this.#info(link.image, signal),
            sourceColumn = source.table.columns.find((c) => c.id === link.columnId);
          if (!sourceColumn || !samePhysicalType(sourceColumn.type, column.type)) state();
          await this.#copyLink(link, signal);
          this.#check(signal);
          const id = (this.#nextScalar = nextId(this.#nextScalar)),
            view = viewOf(scalar);
          view.setFloat64(0, 0, true);
          view.setFloat64(8, column.id, true);
          await this.scope.directory.put(SCALAR, id, scalar);
          this.#check(signal);
          if (previous) {
            await this.#get(SCALAR, previous, scalar);
            viewOf(scalar).setFloat64(0, id, true);
            await this.scope.directory.put(SCALAR, previous, scalar);
            this.#check(signal);
          } else heads[side] = id;
          previous = id;
          await this.scope.checkpoint();
          this.#check(signal);
        }
      }
      const id = (this.#nextImage = nextId(this.#nextImage)),
        header = this.#header ?? state(),
        view = viewOf(header);
      header.fill(0);
      view.setFloat64(0, heads[0] ?? 0, true);
      view.setFloat64(8, heads[1] ?? 0, true);
      view.setFloat64(16, table.id, true);
      view.setFloat64(24, table.schemaVersion, true);
      view.setUint8(32, old ? 1 : 0);
      view.setUint8(33, next ? 1 : 0);
      view.setUint32(36, table.columns.length, true);
      await this.scope.directory.put(IMAGE, id, header);
      this.#check(signal);
      return { spoolId: this.scope.rootId, row: id };
    });
  }
  /** Copy a selected source descriptor through the prepaid buffers, validating the
   * complete source chain. No scalar payload is decoded/copied or leased. */
  async #copyLink(link: RegistryImageLink, signal: AbortSignal): Promise<void> {
    const { table, oldHead, nextHead } = await this.#info(link.image, signal),
      scalar = this.#scalar ?? state(),
      header = this.#header ?? state();
    let cursor = link.side === "old" ? oldHead : nextHead,
      found = false;
    if (!cursor) state();
    for (const column of table.columns) {
      await this.#get(SCALAR, cursor, scalar);
      this.#check(signal);
      const view = viewOf(scalar);
      if (view.getFloat64(8, true) !== column.id) corrupt();
      cursor = view.getFloat64(0, true);
      if (column.id === link.columnId) {
        header.set(scalar);
        found = true;
      }
    }
    if (!found || cursor !== 0) corrupt();
    scalar.set(header);
  }
  #validateProjection(table: RegistryImageTable, projection: RowBindingProjection): void {
    for (const side of [projection.old, projection.new])
      for (const id of side) if (!table.columns.some((column) => column.id === id)) state();
  }
  async #walk(
    table: RegistryImageTable,
    head: number,
    selected: readonly number[] | null,
    visit: (position: number, scalar: Uint8Array) => MaybePromise<void>,
    signal: AbortSignal,
  ): Promise<void> {
    const scalar = this.#scalar;
    const view = this.#scalarView;
    if (!scalar || !view) state();
    for (let position = 0; position < table.columns.length; position++) {
      const column = table.columns[position];
      if (!column) corrupt();
      this.#check(signal);
      const cp = this.scope.checkpoint();
      if (cp instanceof Promise) await cp;
      this.#check(signal);
      await this.#get(SCALAR, head, scalar);
      this.#check(signal);
      const next = view.getFloat64(0, true);
      if (view.getFloat64(8, true) !== column.id) corrupt();
      if (selected === null || selected.includes(column.id)) {
        const res = visit(position, scalar);
        if (res instanceof Promise) await res;
      }
      head = next;
    }
    if (head !== 0) corrupt();
  }
  enableRowCache(imageId: number): void {
    this.#cacheTargetId = imageId;
    if (this.#cached !== null && this.#cached.id !== imageId) this.#clearCached();
  }
  clearRowCache(): void {
    this.#cacheTargetId = 0;
    this.#clearCached();
  }
  #clearCached(): void {
    const entry = this.#cached;
    if (entry === null) return;
    this.#cached = null;
    this.#scope?.charge.free(entry.bytes);
  }
  /**
   * Fast non-copying binding lookup for direct trigger bodies. Hits the 1-row resident cache when
   * available, or reads only the requested scalar columns into a short-lived charged slice without
   * waiting. Returns null if the row does not fit the small-row budget so the caller falls back.
   */
  async readBindingsFast(
    ref: RowImageRef,
    tableId: number,
    bindings: ReadonlyArray<{
      readonly source: "old" | "new";
      readonly position: number;
      readonly columnId: number;
    }>,
    signal: AbortSignal,
  ): Promise<{ readonly vectors: readonly Vector[]; readonly release: () => void } | null> {
    this.#check(signal);
    this.#origin(ref);
    if (bindings.length === 0) return { vectors: [], release: NOOP };
    const cached = this.#cached;
    if (cached !== null && cached.id === ref.row) {
      if (cached.tableId !== tableId) state();
      const vectors = new Array<Vector>(bindings.length);
      for (let i = 0; i < bindings.length; i++) {
        const b = bindings[i];
        if (b === undefined) state();
        const side = b.source === "old" ? cached.old : cached.next;
        const vec = side?.[b.position];
        if (vec === undefined) state();
        vectors[i] = vec;
      }
      return { vectors, release: NOOP };
    }
    if (this.#pending || this.#lease) return null;
    const populateCache = ref.row === this.#cacheTargetId;
    return this.#work(async () => {
      const { table, oldHead, nextHead, hasOld, hasNext } = await this.#info(ref, signal);
      if (table.id !== tableId) state();
      if (populateCache) {
        let scalarBytes = 0;
        const widths = new Array<number>(table.columns.length).fill(0);
        const measure = (recordWidth: boolean) => (position: number, scalar: Uint8Array) => {
          const column = table.columns[position];
          if (!column) corrupt();
          scalarBytes += registryScalarBytes(scalar, column.type);
          if (recordWidth) widths[position] = registryScalarVarlenBytes(scalar, column.type);
        };
        if (hasOld) await this.#walk(table, oldHead, null, measure(false), signal);
        if (hasNext) await this.#walk(table, nextHead, null, measure(true), signal);
        const bytes = 2 * table.columns.length * 256 + scalarBytes;
        if (scalarBytes > 4096 || bytes > 16384 || !this.scope.charge.allocate(bytes)) return null;
        const old = hasOld ? new Array<Vector>(table.columns.length) : null;
        const next = hasNext ? new Array<Vector>(table.columns.length) : null;
        let stored = false;
        try {
          const load = (target: Vector[]) => async (position: number, scalar: Uint8Array) => {
            const column = table.columns[position];
            if (!column) corrupt();
            target[position] = await loadRegistryScalar(
              scalar,
              column.type,
              this.scope.fragments,
              this.scope.charge,
              async () => {
                const cp = this.scope.checkpoint();
                if (cp instanceof Promise) await cp;
                this.#check(signal);
              },
              signal,
            );
            this.#check(signal);
          };
          if (old) await this.#walk(table, oldHead, null, load(old), signal);
          if (next) await this.#walk(table, nextHead, null, load(next), signal);
          this.#clearCached();
          this.#cached = { id: ref.row, tableId: table.id, old, next, widths, bytes };
          stored = true;
        } finally {
          if (!stored) this.scope.charge.free(bytes);
        }
        const vectors = new Array<Vector>(bindings.length);
        for (let i = 0; i < bindings.length; i++) {
          const b = bindings[i];
          if (b === undefined) state();
          const side = b.source === "old" ? old : next;
          const vec = side?.[b.position];
          if (vec === undefined) state();
          vectors[i] = vec;
        }
        return { vectors, release: NOOP };
      }
      const oldCols: number[] = [];
      const newCols: number[] = [];
      for (const b of bindings) {
        if (b.source === "old") {
          if (!hasOld) state();
          if (!oldCols.includes(b.columnId)) oldCols.push(b.columnId);
        } else {
          if (!hasNext) state();
          if (!newCols.includes(b.columnId)) newCols.push(b.columnId);
        }
      }
      let scalarBytes = 0;
      const measure = (position: number, scalar: Uint8Array) => {
        const column = table.columns[position];
        if (!column) corrupt();
        scalarBytes += registryScalarBytes(scalar, column.type);
      };
      if (oldCols.length > 0) await this.#walk(table, oldHead, oldCols, measure, signal);
      if (newCols.length > 0) await this.#walk(table, nextHead, newCols, measure, signal);
      const held = (oldCols.length + newCols.length) * 256 + scalarBytes;
      if (scalarBytes > 4096 || held > 16384 || !this.scope.charge.allocate(held)) return null;
      const loadedOld =
        oldCols.length > 0 ? new Array<Vector | undefined>(table.columns.length) : null;
      const loadedNew =
        newCols.length > 0 ? new Array<Vector | undefined>(table.columns.length) : null;
      let handed = false;
      try {
        const load =
          (target: Array<Vector | undefined>) => async (position: number, scalar: Uint8Array) => {
            const column = table.columns[position];
            if (!column) corrupt();
            target[position] = await loadRegistryScalar(
              scalar,
              column.type,
              this.scope.fragments,
              this.scope.charge,
              async () => {
                const cp = this.scope.checkpoint();
                if (cp instanceof Promise) await cp;
                this.#check(signal);
              },
              signal,
            );
            this.#check(signal);
          };
        if (loadedOld) await this.#walk(table, oldHead, oldCols, load(loadedOld), signal);
        if (loadedNew) await this.#walk(table, nextHead, newCols, load(loadedNew), signal);
        const vectors = new Array<Vector>(bindings.length);
        for (let i = 0; i < bindings.length; i++) {
          const b = bindings[i];
          if (b === undefined) state();
          const vec = (b.source === "old" ? loadedOld : loadedNew)?.[b.position];
          if (vec === undefined) state();
          vectors[i] = vec;
        }
        let freed = false;
        const charge = this.scope.charge;
        handed = true;
        return {
          vectors,
          release: () => {
            if (freed) return;
            freed = true;
            charge.free(held);
          },
        };
      } finally {
        if (!handed) this.scope.charge.free(held);
      }
    });
  }
  readRowBindings(
    ref: RowImageRef,
    projection: RowBindingProjection,
    signal: AbortSignal,
  ): Promise<RowBindingLease> {
    return this.#read(ref, projection, signal);
  }
  async readRowImages(ref: RowImageRef, signal: AbortSignal): Promise<RowImageLease> {
    if (
      this.#transient !== null &&
      ref.spoolId === this.scope.rootId &&
      ref.row === this.#transient.id
    ) {
      this.#check(signal);
      if (this.#pending || this.#lease) state();
      const entry = this.#transient;
      const oldBatch: Batch | null =
        entry.old === null ? null : { length: 1, selection: null, columns: entry.old };
      const nextBatch: Batch | null =
        entry.next === null ? null : { length: 1, selection: null, columns: entry.next };
      let released = false,
        retire!: () => void;
      this.#lease = new Promise<void>((resolve) => {
        retire = resolve;
      });
      const check = () => {
        if (released) state();
      };
      return {
        tableId: entry.tableId,
        get old() {
          check();
          return oldBatch;
        },
        get new() {
          check();
          return nextBatch;
        },
        release: () => {
          if (released) return;
          released = true;
          if (this.#transient === entry) this.#transient = null;
          this.#lease = null;
          retire();
        },
      };
    }
    if (this.#cached !== null && ref.spoolId === this.scope.rootId && ref.row === this.#cached.id) {
      this.#check(signal);
      if (this.#pending || this.#lease) state();
      const entry = this.#cached;
      const oldBatch: Batch | null =
        entry.old === null ? null : { length: 1, selection: null, columns: entry.old };
      const nextBatch: Batch | null =
        entry.next === null ? null : { length: 1, selection: null, columns: entry.next };
      let released = false,
        retire!: () => void;
      this.#lease = new Promise<void>((resolve) => {
        retire = resolve;
      });
      const check = () => {
        if (released) state();
      };
      return {
        tableId: entry.tableId,
        get old() {
          check();
          return oldBatch;
        },
        get new() {
          check();
          return nextBatch;
        },
        release: () => {
          if (released) return;
          released = true;
          this.#lease = null;
          retire();
        },
      };
    }
    const lease = await this.#read(ref, null, signal);
    try {
      const batch = (columns: RowBindingLease["old"]): Batch | null => {
        if (!columns) return null;
        // A full read never has unread slots; keep the exact same clearing array as the lease.
        if (columns.some((column) => column === ROW_IMAGE_UNREAD)) state();
        return { length: 1, selection: null, columns: columns as readonly Vector[] };
      };
      const old = batch(lease.old),
        next = batch(lease.new);
      return {
        tableId: lease.tableId,
        get old() {
          void lease.old;
          return old;
        },
        get new() {
          void lease.new;
          return next;
        },
        release: () => lease.release(),
      };
    } catch (error) {
      lease.release();
      throw error;
    }
  }
  #origin(ref: RowImageRef): void {
    if (
      ref.spoolId !== this.scope.rootId ||
      !Number.isSafeInteger(ref.row) ||
      ref.row < 1 ||
      ref.row > this.#nextImage
    )
      state();
  }
  async #info(ref: RowImageRef, signal: AbortSignal) {
    const header = this.#header;
    const view = this.#headerView;
    if (!header || !view) state();
    await this.#get(IMAGE, ref.row, header);
    this.#check(signal);
    const table = this.scope.catalog.table(view.getFloat64(16, true));
    if (
      table?.schemaVersion !== view.getFloat64(24, true) ||
      table.columns.length !== view.getUint32(36, true) ||
      view.getUint8(32) > 1 ||
      view.getUint8(33) > 1
    )
      corrupt();
    const oldHead = view.getFloat64(0, true),
      nextHead = view.getFloat64(8, true),
      hasOld = view.getUint8(32) === 1,
      hasNext = view.getUint8(33) === 1;
    if (
      (!hasOld && !hasNext) ||
      !Number.isSafeInteger(oldHead) ||
      !Number.isSafeInteger(nextHead) ||
      oldHead < 0 ||
      nextHead < 0 ||
      hasOld !== oldHead > 0 ||
      hasNext !== nextHead > 0
    )
      corrupt();
    return { table, oldHead, nextHead, hasOld, hasNext };
  }
  /** Fill caller-prepaid physical-column widths before writer progress preparation. Only
   * directory records are read: no payload, decoded image lease, or independent admission.
   * The caller keeps this scalar array through prepare, then borrows the actual image. */
  describe(ref: RowImageRef, widths: number[], signal: AbortSignal): Promise<NativeImageShape> {
    this.#check(signal);
    this.#origin(ref);
    if (this.#transient !== null && ref.row === this.#transient.id) {
      if (this.#pending || this.#lease) state();
      const entry = this.#transient;
      if (widths.length !== entry.widths.length) state();
      for (let i = 0; i < widths.length; i++) widths[i] = entry.widths[i] ?? 0;
      return Promise.resolve({
        tableId: entry.tableId,
        hasOld: entry.old !== null,
        hasNew: entry.next !== null,
      });
    }
    if (this.#cached !== null && ref.row === this.#cached.id) {
      if (this.#pending || this.#lease) state();
      const entry = this.#cached;
      if (widths.length !== entry.widths.length) state();
      for (let i = 0; i < widths.length; i++) widths[i] = entry.widths[i] ?? 0;
      return Promise.resolve({
        tableId: entry.tableId,
        hasOld: entry.old !== null,
        hasNew: entry.next !== null,
      });
    }
    return this.#work(async () => {
      const { table, nextHead, hasOld, hasNext } = await this.#info(ref, signal);
      if (widths.length !== table.columns.length) state();
      widths.fill(0);
      if (hasNext)
        await this.#walk(
          table,
          nextHead,
          null,
          (position, scalar) => {
            const column = table.columns[position];
            if (!column) corrupt();
            widths[position] = registryScalarVarlenBytes(scalar, column.type);
          },
          signal,
        );
      this.#check(signal);
      return { tableId: table.id, hasOld, hasNew: hasNext };
    });
  }
  #read(
    ref: RowImageRef,
    projection: RowBindingProjection | null,
    signal: AbortSignal,
  ): Promise<RowBindingLease> {
    if (this.#signal !== null && (signal === this.scope.signal || signal === this.#signal)) {
      const own = this.#signal;
      this.#check(own);
      this.#origin(ref);
      return this.#readWork(ref, projection, own);
    }
    // Linked for this read only (next/signals.ts), released on every exit including a synchronous
    // throw from `#readWork`; any lease that arrives after a source aborted is released
    // (`withLinkedSignal`).
    return withLinkedSignal(
      [signal, this.scope.signal, this.#stop.signal],
      (linked) => {
        this.#check(linked);
        this.#origin(ref);
        return this.#readWork(ref, projection, linked);
      },
      (late) => {
        late.release();
      },
    );
  }
  #readWork(
    ref: RowImageRef,
    projection: RowBindingProjection | null,
    signal: AbortSignal,
  ): Promise<RowBindingLease> {
    return this.#work(async () => {
      const { table, oldHead, nextHead, hasOld, hasNext } = await this.#info(ref, signal);
      if (projection) this.#validateProjection(table, projection);
      let scalarBytes = 0,
        workspace = 0,
        copyBytes = 0;
      // A binding read (a projection) also funds one binding copy of each column it reads, sized
      // from the same records before anything is decoded (registry-scalar.ts bindingCopyBytes).
      const copies = projection
        ? {
            old: hasOld ? new Array<number>(table.columns.length).fill(0) : null,
            new: hasNext ? new Array<number>(table.columns.length).fill(0) : null,
          }
        : null;
      const measure = (side: number[] | null) => (position: number, scalar: Uint8Array) => {
        const column = table.columns[position];
        if (!column) corrupt();
        const retained = registryScalarBytes(scalar, column.type);
        scalarBytes += retained;
        workspace = Math.max(workspace, registryScalarWorkspaceBytes(scalar, column.type));
        if (side) {
          const copy = bindingCopyBytes(scalar, column.type);
          side[position] = copy;
          copyBytes += copy;
        }
        if (!Number.isSafeInteger(scalarBytes) || !Number.isSafeInteger(copyBytes)) corrupt();
      };
      if (hasOld)
        await this.#walk(
          table,
          oldHead,
          projection?.old ?? null,
          measure(copies?.old ?? null),
          signal,
        );
      else if (oldHead !== 0) corrupt();
      if (hasNext)
        await this.#walk(
          table,
          nextHead,
          projection?.new ?? null,
          measure(copies?.new ?? null),
          signal,
        );
      else if (nextHead !== 0) corrupt();
      const bytes = 2 * table.columns.length * 1024 + scalarBytes;
      // No image lease or native input progress is held here. The host owns the shared
      // progress step and may wait cancellably. It funds exactly what that step allocates: this
      // lease (`bytes`, allocated next; funding the step releases idle credit above it, so no
      // earlier slack can be relied on) and the decode workspace, and for a binding read one
      // binding copy of each read column (bindingCopyBytes, what BindingScope charges). The lease
      // already holds every decoded payload: counting the payload again would refuse a write
      // whose need fits the cap.
      // Free any single-row cache before a funding wait so no optional scratch survives a wait.
      this.#clearCached();
      await this.scope.prepare(bytes + workspace + (copies ? copyBytes : 0), signal);
      this.#check(signal);
      if (!this.scope.charge.allocate(bytes)) throw new RangeError("Image lease must be admitted");
      let old: Array<Vector | typeof ROW_IMAGE_UNREAD> | null = null,
        next: Array<Vector | typeof ROW_IMAGE_UNREAD> | null = null;
      let transferred = false;
      try {
        old = hasOld ? [] : null;
        next = hasNext ? [] : null;
        for (let remaining = table.columns.length; remaining > 0; remaining--) {
          old?.push(ROW_IMAGE_UNREAD);
          next?.push(ROW_IMAGE_UNREAD);
        }
        const load =
          (target: Array<Vector | typeof ROW_IMAGE_UNREAD>) =>
          async (position: number, scalar: Uint8Array) => {
            const column = table.columns[position];
            if (!column) corrupt();
            target[position] = await loadRegistryScalar(
              scalar,
              column.type,
              this.scope.fragments,
              this.scope.charge,
              async () => {
                await this.scope.checkpoint();
                this.#check(signal);
              },
              signal,
            );
            this.#check(signal);
          };
        if (old) await this.#walk(table, oldHead, projection?.old ?? null, load(old), signal);
        if (next) await this.#walk(table, nextHead, projection?.new ?? null, load(next), signal);
        this.#check(signal);
        const charge = this.scope.charge;
        let released = false,
          retire!: () => void;
        this.#lease = new Promise<void>((resolve) => {
          retire = resolve;
        });
        const check = () => {
          if (released) state();
        };
        transferred = true;
        return {
          tableId: table.id,
          ...(copies ? { copyBytes: copies } : {}),
          get old() {
            check();
            return old;
          },
          get new() {
            check();
            return next;
          },
          release: () => {
            if (released) return;
            released = true;
            if (old) old.length = 0;
            if (next) next.length = 0;
            charge.free(bytes);
            this.#lease = null;
            retire();
          },
        };
      } finally {
        if (!transferred) {
          if (old) old.length = 0;
          if (next) next.length = 0;
          this.scope.charge.free(bytes);
        }
      }
    });
  }
  close(): Promise<void> {
    return (this.#closing ??= (async () => {
      this.#closed = true;
      this.#stop.abort(new TypeError("Native row images are closed"));
      await this.#pending?.catch(() => undefined);
      await this.#lease;
      this.#header = this.#scalar = null;
      this.#headerView = this.#scalarView = null;
      this.#transient = null;
      this.#cacheTargetId = 0;
      this.#clearCached();
      this.#signal = null;
      this.#pending = null;
      this.#failure = null;
      this.scope.charge.free(REGISTRY_IMAGE_BYTES);
      this.#scope = null;
    })());
  }
}
