import { captureWriterExtents, type CapturedWriterExtents } from "../storage/writer-extents.js";
import type { ChangeFeed } from "../access/changes.js";
/** Portable input -> private native generation -> ONE durable publication, after footer AND EOF.
 * The target factory owns a settled/exclusive owner (no active WritePath or background writers).
 * Publication rejection is indeterminate: close/reopen, never abort possibly published extents.
 */
import { freshDatabaseIdentity, nextDatabaseIdentity } from "../format/database-identity.js";
import { indexKeyKind } from "../keys/key-encoding.js";
import { MemtableMemoryError } from "./bytes.js";
import { SnapshotIndexes } from "./snapshot-index.js";
import {
  holderChain,
  MemoryAdmissionError,
  type Grant,
  type MemoryGovernor,
} from "../memory/governor.js";
import {
  SnapshotReplay,
  SnapshotSourcePrefix,
  type ReplayableSnapshotInput,
} from "./snapshot-source.js";
import type { CatalogView, TableDef } from "../access/catalog.js";
import type { FtsWriteRenderer } from "../access/fts-write.js";
import { MAX_LSN } from "../access/snapshot.js";
import {
  MAX_FTS_TOKENS_PER_DOCUMENT,
  MAX_INDEXED_STRING_CHARACTERS,
  tokenize,
} from "../full-text.js";
import {
  writeFtsInsertDelta,
  type FtsInsertDocument,
  type FtsInsertPosting,
} from "../format/fts-append.js";
import {
  FTS_JOURNAL_ENTRIES,
  writeFtsJournal,
  type FtsJournalEntry,
} from "../format/fts-journal.js";
import { layoutOf } from "../types.js";
import { decodeUtf8 } from "../vector/varlen.js";
import type { Batch, FlatVector, Vector } from "../vector/vector.js";
import { FTS_PREPARE_DESCRIPTOR_BYTES } from "./fts-prepare.js";
import { compatibleFtsRenderer } from "./fts-renderer.js";
import {
  MANIFEST_FORMAT_VERSION,
  type ColumnTotals,
  type ColumnChunk,
  type GroupRef,
  type ManifestRoot,
  type TableRoot,
} from "../format/manifest.js";
import {
  decodeManifestRoot,
  encodeGroupIndex,
  encodeGroupPage,
  encodeManifestRoot,
  encodeTableStatistics,
  ParseBudgetError,
  type GroupPageEntry,
} from "../format/manifest-codec.js";
import {
  SnapshotBudgetError,
  SnapshotKind,
  SnapshotStreamReader,
  snapshotU53,
  type SnapshotWork,
} from "../format/snapshot.js";
import { ExtentListKeeper } from "../storage/extent-list.js";
import {
  ReadDeniedError,
  type BlobRef,
  type ByteBudget,
  type ExtentSpace,
  type ExtentWriter,
  type PublishChange,
} from "../storage/extents.js";
import { decodeSnapshotCatalog, type SnapshotHorizon } from "./snapshot-catalog.js";
import { writeCatalogStorage } from "./catalog-storage.js";
import { UnsupportedCatalogError } from "./catalog-records.js";
import { SnapshotFormatError } from "../format/snapshot.js";
import { StoreCorruptionError } from "../storage/contract.js";
import { DurableFormatError } from "../durable-format.js";
import type { Catalog } from "./catalog.js";
import { SnapshotScopeError } from "./snapshot-export.js";
import {
  fillSnapshotFlat,
  SnapshotNativeBuilder,
  snapshotBlockEnd,
  snapshotFlat,
} from "./snapshot-native.js";
import {
  SnapshotAccount,
  SnapshotColumnBytes,
  SnapshotStagedColumn,
  snapshotCheck,
  snapshotPace,
} from "./snapshot-stage.js";

export interface SnapshotLoadTarget {
  /** Owner-lifetime feed, if observers survive the exclusive offline replacement. */
  readonly changes?: ChangeFeed;
  readonly space: ExtentSpace;
  readonly epoch: number;
  /** Settled old incarnation's last LSN, INCLUDING committed log-only state. */
  readonly currentLsn: number;
  /** Logical emptiness after recovery, not merely a null/empty durable root. */
  readonly empty: boolean;
  /** Releases the exclusive owner; successful callers reopen the ordinary write path. */
  close(): Promise<void>;
}
export interface SnapshotTableCheckEvaluator {
  /** Column IDs read by the table's CHECK expressions (`null` means decode every column). */
  readonly requiredColumnIds: ReadonlySet<number> | null;
  /** Evaluates all CHECKs over `batch` (catalog column order). Rejects FALSE/errors with SnapshotFormatError. */
  checkBatch(batch: Batch): void;
  close(): void;
}
export interface SnapshotCheckValidator {
  /** Validates all CHECK definitions in `catalog` before target acquisition (optional fast check). */
  validateCatalog?(catalog: CatalogView): void;
  /** Prepares a bounded per-table CHECK evaluator charged to `budget`. */
  prepare(
    catalog: CatalogView,
    table: TableDef,
    budget: ByteBudget,
    work: SnapshotWork,
  ): SnapshotTableCheckEvaluator;
}
export interface SnapshotScopeOptions {
  /** When true (offline load), require load-time capabilities (checkValidator / ftsRenderer). */
  readonly requireLoadCapabilities?: boolean;
  readonly checkValidator?: SnapshotCheckValidator;
  readonly ftsRenderer?: FtsWriteRenderer;
}
export interface SnapshotLoadOptions extends SnapshotWork {
  readonly replace?: boolean;
  /** Caller-owned irreducible credit in this governor, outside the attempt. Excludes the
   * source's retainedBytes. Read again after unwind: transport may have released payload. */
  readonly retainedBytes?: () => number;
  /** The part of `retainedBytes` held as a registered permanent holding (the owner's spill
   * credit): every bound counts it already, so what the load keeps while it waits leaves it out. */
  readonly permanentBytes?: () => number;
  /**
   * Called with the new root's byte length just before it is published: a caller that must read
   * the published root slots back afterwards (to decide whether a lost acknowledgement published)
   * funds that read here (it may wait for memory, reporting `kept`, the load's own grant, among
   * what stays held while it waits), and throws to refuse the publication.
   */
  readonly beforePublish?: (rootBytes: number, kept: readonly Grant[]) => void | Promise<void>;
  /** The store's durable root write, at its boundary (`PublishChange.durableWrite`). */
  readonly durableWrite?: NonNullable<PublishChange["durableWrite"]>;
  /** Owner-supplied offline CHECK evaluator (`write/` cannot import `lower/` or `exec/`). */
  readonly checkValidator?: SnapshotCheckValidator;
  /** Owner-supplied FTS value renderer (`write/` renders text/enum/bool natively when omitted). */
  readonly ftsRenderer?: FtsWriteRenderer;
  /** Keep small (<= 256 KiB) staged column blocks in governor-charged memory instead of scratch extents. Defaults to true. */
  readonly inlineStaging?: boolean;
}

const CHECK_BATCH_VARLEN_BYTES = 1 << 20;
const FTS_FALLBACK_RENDER_WORKSPACE = 256 * 1024;
const FTS_DELTA_SCRATCH_BYTES = 512 * 1024;

function canRenderFtsWithoutRenderer(kind: string): boolean {
  return kind === "text" || kind === "enum" || kind === "bool";
}

function renderFallbackFtsValue(vector: FlatVector, row: number): string | undefined {
  if (vector.type.kind === "bool") return undefined;
  if (vector.validity !== null && ((vector.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0)
    return undefined;
  if (vector.data.layout !== "varlen")
    throw new SnapshotScopeError(
      "Portable snapshot FTS reconstruction for non-text columns requires an ftsRenderer",
    );
  const start = vector.data.offsets[row] ?? 0,
    end = vector.data.offsets[row + 1] ?? 0;
  if (end - start > 4 * MAX_INDEXED_STRING_CHARACTERS)
    throw new RangeError("Full-text values cannot exceed 16384 characters");
  return decodeUtf8(vector.data, row);
}

export function validateSnapshotScope(catalog: Catalog, options: SnapshotScopeOptions = {}): void {
  const requireCaps = options.requireLoadCapabilities === true;
  if (requireCaps && catalog.fts.length > 0) {
    const renderer = compatibleFtsRenderer(options.ftsRenderer ?? null);
    if (options.ftsRenderer !== undefined && renderer === null)
      throw new SnapshotScopeError("Incompatible portable FTS renderer semantics");
    if (renderer === null) {
      for (const def of catalog.fts) {
        const table = catalog.table(def.tableId);
        const column = table?.columns.find((candidate) => candidate.id === def.columnId);
        snapshotCheck(column !== undefined, "Unresolved imported FTS column");
        if (!canRenderFtsWithoutRenderer(column.type.kind))
          throw new SnapshotScopeError(
            "Portable snapshot FTS reconstruction for non-text columns requires an ftsRenderer",
          );
      }
    }
  }
  for (const table of catalog.tables) {
    for (const index of table.indexes) {
      snapshotCheck(
        index.role !== "primary" || (index.unique && table.primaryKey === index.id),
        "Orphan/nonunique imported PRIMARY definition",
      );
      let equality = false;
      for (const id of index.columnIds) {
        const column = table.columns.find((column) => column.id === id);
        snapshotCheck(column !== undefined, "Unresolved imported index column");
        try {
          if (indexKeyKind(column.type) === "equality") equality = true;
        } catch {
          throw new SnapshotScopeError("Unindexable portable index type");
        }
      }
      snapshotCheck(
        !equality || index.kind === "equality",
        "Ordered enum index cannot preserve its semantics",
      );
    }
    if (requireCaps && table.checks.length > 0 && options.checkValidator === undefined)
      throw new SnapshotScopeError("Portable snapshot CHECK validation requires a checkValidator");
  }
}

async function checkStagedBlock(
  table: TableDef,
  staged: readonly SnapshotStagedColumn[],
  blockRows: number,
  space: ExtentSpace,
  evaluator: SnapshotTableCheckEvaluator,
  budget: ByteBudget,
  work: SnapshotWork,
): Promise<void> {
  const byId = new Map<number, SnapshotStagedColumn>();
  for (const column of staged) byId.set(column.column.id, column);
  const required = evaluator.requiredColumnIds;
  const needed = table.columns.map((column) => required === null || required.has(column.id));
  const neededCount = needed.filter(Boolean).length;
  const unusedAccount = new SnapshotAccount(budget);
  const record = new Uint8Array(64);
  try {
    unusedAccount.take(Math.max(128, (table.columns.length - neededCount) * 256));
    const nullScalars = table.columns.map((column, i) =>
      needed[i] ? null : snapshotFlat(column.type, 1, 0),
    );
    for (let from = 0; from < blockRows;) {
      await snapshotPace(work);
      let to = from;
      let totalVarlen = 0;
      const colVarlen = new Array<number>(table.columns.length).fill(0);
      for (; to < blockRows; to++) {
        let rowVarlen = 0;
        for (let i = 0; i < table.columns.length; i++) {
          if (!needed[i]) continue;
          const col = table.columns[i];
          if (col === undefined || layoutOf(col.type) !== "varlen") continue;
          const stagedCol = byId.get(col.id);
          snapshotCheck(stagedCol !== undefined, "Missing staged CHECK column");
          const length = stagedCol.lengths[to] ?? 0xffffffff;
          if (length !== 0xffffffff) rowVarlen += length;
        }
        if (to > from && totalVarlen + rowVarlen > CHECK_BATCH_VARLEN_BYTES) break;
        totalVarlen += rowVarlen;
        for (let i = 0; i < table.columns.length; i++) {
          if (!needed[i]) continue;
          const col = table.columns[i];
          if (col === undefined || layoutOf(col.type) !== "varlen") continue;
          const stagedCol = byId.get(col.id);
          if (stagedCol === undefined) continue;
          const length = stagedCol.lengths[to] ?? 0xffffffff;
          if (length !== 0xffffffff) colVarlen[i] = (colVarlen[i] ?? 0) + length;
        }
      }
      const batchRows = to - from;
      const batchAccount = new SnapshotAccount(budget);
      try {
        batchAccount.take(neededCount * 32768 + totalVarlen + 4096);
        const columns: Vector[] = [];
        for (let i = 0; i < table.columns.length; i++) {
          const col = table.columns[i];
          snapshotCheck(col !== undefined, "Missing CHECK column definition");
          if (!needed[i]) {
            const value = nullScalars[i];
            snapshotCheck(value !== null && value !== undefined, "Missing constant CHECK vector");
            columns.push({ form: "constant", type: col.type, length: batchRows, value });
            continue;
          }
          const stagedCol = byId.get(col.id);
          snapshotCheck(stagedCol !== undefined, "Missing staged CHECK column");
          const flat = snapshotFlat(col.type, batchRows, colVarlen[i] ?? 0);
          const source = new SnapshotColumnBytes(stagedCol, space);
          try {
            await fillSnapshotFlat(stagedCol, source, from, to, flat, record);
          } finally {
            source.close();
          }
          columns.push(flat);
        }
        evaluator.checkBatch({ length: batchRows, columns, selection: null });
      } finally {
        batchAccount.close();
      }
      from = to;
    }
  } finally {
    unusedAccount.close();
  }
}

/** Bounded offline FTS postings & journal builder for portable snapshot loads. */
class SnapshotFtsBuilder {
  readonly #account: SnapshotAccount;
  readonly #entries: FtsJournalEntry[] = [];
  readonly #invalidated = new Set<number>();
  readonly #renderer: FtsWriteRenderer | null;
  #preparedRef: BlobRef | null = null;
  #ordinal = 0;
  #entryCharge = 0;
  constructor(
    readonly catalog: Catalog,
    readonly space: ExtentSpace,
    readonly writer: ExtentWriter,
    readonly budget: ByteBudget,
    readonly work: SnapshotWork,
    renderer: FtsWriteRenderer | null,
  ) {
    this.#renderer = compatibleFtsRenderer(renderer);
    this.#account = new SnapshotAccount(budget);
    this.#account.take(4096);
  }
  async #flushEntries(): Promise<void> {
    if (this.#entries.length === 0) return;
    this.#preparedRef = await writeFtsJournal(
      {
        kind: "prepared",
        transaction: 1,
        ordinal: ++this.#ordinal,
        previous: this.#preparedRef,
        entries: this.#entries,
      },
      this.budget,
      this.writer,
      this.work.signal,
    );
    this.#entries.length = 0;
    if (this.#entryCharge > 0) {
      this.#account.free(this.#entryCharge);
      this.#entryCharge = 0;
    }
  }
  async #putEntry(entry: FtsJournalEntry): Promise<void> {
    this.#account.take(FTS_PREPARE_DESCRIPTOR_BYTES);
    this.#entryCharge += FTS_PREPARE_DESCRIPTOR_BYTES;
    this.#entries.push(entry);
    if (this.#entries.length === FTS_JOURNAL_ENTRIES) await this.#flushEntries();
  }
  async append(
    table: TableDef,
    staged: readonly SnapshotStagedColumn[],
    blockRows: number,
    firstRowId: number,
  ): Promise<void> {
    const defs = this.catalog.fts.filter(
      (def) => def.tableId === table.id && !this.#invalidated.has(def.id),
    );
    if (defs.length === 0 || blockRows === 0) return;
    const record = new Uint8Array(64);
    for (const def of defs) {
      await snapshotPace(this.work);
      const stagedCol = staged.find((col) => col.column.id === def.columnId);
      snapshotCheck(stagedCol !== undefined, "Missing staged FTS column");
      const identity = {
        tableId: def.tableId,
        schemaVersion: table.schemaVersion,
        ftsId: def.id,
        columnId: def.columnId,
        generation: 1,
        mutationEpoch: 0,
      };
      const blockAccount = new SnapshotAccount(this.budget);
      const docs: FtsInsertDocument[] = [];
      const postings: FtsInsertPosting[] = [];
      const termUnits = new Uint16Array(128);
      const detachTerm = (term: string): string => {
        // Copy raw UTF-16 code units into a fresh flat string (matching format/fts-append.ts) so
        // V8 sliced strings cannot pin NFKC-expanded row strings across a block after rowAccount
        // closes, while preserving lone surrogates produced by 32-unit token truncation.
        const length = term.length;
        if (length <= termUnits.length) {
          for (let i = 0; i < length; i++) termUnits[i] = term.charCodeAt(i);
          return String.fromCharCode(...termUnits.subarray(0, length));
        }
        let copy = "";
        for (let i = 0; i < length; i++) copy += String.fromCharCode(term.charCodeAt(i));
        return copy;
      };
      let batchTokens = 0;
      let invalid = false;
      const flushDelta = async () => {
        if (docs.length === 0) return;
        postings.sort((a, b) => (a.term < b.term ? -1 : a.term > b.term ? 1 : a.id - b.id));
        const delta = await writeFtsInsertDelta(
          (async function* () {
            for (const doc of docs) yield doc;
          })(),
          (async function* () {
            for (const post of postings) yield post;
          })(),
          this.budget,
          this.writer,
          this.work.signal,
        );
        try {
          await this.#putEntry({
            ...identity,
            kind: "insert",
            documents: delta.documents,
            terms: delta.terms,
          });
        } finally {
          delta.release();
        }
        docs.length = 0;
        postings.length = 0;
        batchTokens = 0;
      };
      try {
        blockAccount.take(FTS_DELTA_SCRATCH_BYTES);
        const type = stagedCol.column.type;
        const isVarlen = layoutOf(type) === "varlen";
        const source = new SnapshotColumnBytes(stagedCol, this.space);
        try {
          for (let row = 0; row < blockRows; row++) {
            await snapshotPace(this.work);
            const id = firstRowId + row;
            const length = stagedCol.lengths[row] ?? 0xffffffff;
            if (length === 0xffffffff || type.kind === "bool") {
              docs.push({ id, length: 0, renderable: false });
              continue;
            }
            if (
              ((type.kind === "text" || type.kind === "enum" || type.kind === "json") &&
                length > 4 * MAX_INDEXED_STRING_CHARACTERS) ||
              (type.kind === "bytes" && length > 8191)
            ) {
              invalid = true;
              break;
            }
            let renderable = false;
            let tokenCount = 0;
            const rowPostings: Array<{ term: string; frequency: number }> = [];
            const rowAccount = new SnapshotAccount(this.budget);
            try {
              const renderWorkspace =
                this.#renderer?.workspaceBytes ?? FTS_FALLBACK_RENDER_WORKSPACE;
              rowAccount.take(32768 + (isVarlen ? length : 0) + renderWorkspace);
              const flat = snapshotFlat(type, 1, isVarlen ? length : 0);
              await fillSnapshotFlat(stagedCol, source, row, row + 1, flat, record);
              let rendered: string | undefined;
              let tokens: string[];
              try {
                rendered =
                  this.#renderer !== null
                    ? this.#renderer.render(flat, 0)
                    : renderFallbackFtsValue(flat, 0);
                tokens = rendered === undefined ? [] : tokenize(rendered);
              } catch (error) {
                if (error instanceof RangeError) {
                  invalid = true;
                  break;
                }
                throw error;
              }
              renderable = rendered !== undefined;
              tokenCount = tokens.length;
              tokens.sort();
              for (let k = 0; k < tokens.length;) {
                const rawTerm = tokens[k];
                snapshotCheck(rawTerm !== undefined, "Missing FTS token");
                let end = k + 1;
                while (tokens[end] === rawTerm) end++;
                rowPostings.push({ term: detachTerm(rawTerm), frequency: end - k });
                k = end;
              }
            } finally {
              rowAccount.close();
            }
            if (batchTokens > 0 && batchTokens + tokenCount > MAX_FTS_TOKENS_PER_DOCUMENT) {
              source.close();
              await flushDelta();
            }
            docs.push({ id, length: tokenCount, renderable });
            for (const entry of rowPostings)
              postings.push({ term: entry.term, id, frequency: entry.frequency });
            batchTokens += tokenCount;
          }
        } finally {
          source.close();
        }
        if (invalid) {
          docs.length = 0;
          postings.length = 0;
          batchTokens = 0;
          this.#invalidated.add(def.id);
          await this.#putEntry({ ...identity, kind: "invalidate" });
        } else {
          await flushDelta();
        }
      } finally {
        docs.length = 0;
        postings.length = 0;
        blockAccount.close();
      }
    }
  }
  async finish(lsn: number): Promise<BlobRef | null> {
    await this.#flushEntries();
    if (this.#preparedRef === null) return null;
    return await writeFtsJournal(
      {
        kind: "checkpoint",
        transaction: 1,
        lsn,
        previous: null,
        staged: this.#preparedRef,
      },
      this.budget,
      this.writer,
      this.work.signal,
    );
  }
  close(): void {
    this.#entries.length = 0;
    this.#entryCharge = 0;
    this.#account.close();
  }
}
class NativeTable {
  readonly account: SnapshotAccount;
  readonly pending: GroupRef[] = [];
  readonly pages: GroupPageEntry[] = [];
  readonly totals: Array<{ columnId: number; nullCount: number; values: number; bytes: number }>;
  rows = 0;
  groups = 0;
  constructor(
    readonly def: TableDef,
    readonly writer: ExtentWriter,
    readonly budget: ByteBudget,
    readonly work: SnapshotWork,
    readonly retained: SnapshotAccount,
  ) {
    this.account = new SnapshotAccount(budget);
    this.account.take(131072 + def.columns.length * 256);
    this.totals = def.columns.map((column) => ({
      columnId: column.id,
      nullCount: 0,
      values: 0,
      bytes: 0,
    }));
  }
  async add(
    group: GroupRef,
    columns: readonly SnapshotStagedColumn[],
    from: number,
    to: number,
    chunks: readonly ColumnChunk[],
  ): Promise<void> {
    this.pending.push(group);
    this.groups++;
    this.rows += group.rowCount;
    for (const column of columns) {
      const total = this.totals.find((total) => total.columnId === column.column.id);
      snapshotCheck(total !== undefined, "Unknown statistics column");
      total.bytes += chunks.find((chunk) => chunk.columnId === column.column.id)?.data.length ?? 0;
      for (let row = from; row < to; row++) {
        const length = column.lengths[row] ?? 0xffffffff;
        if (length === 0xffffffff) total.nullCount++;
        else {
          total.values++;
          // Raw logical lengths do not describe native chunk residency.
        }
      }
    }
    if (this.pending.length === 64) await this.flush();
  }
  async flush(): Promise<void> {
    if (this.pending.length === 0) return;
    await snapshotPace(this.work);
    this.account.take(512);
    this.retained.take(512);
    const written = await this.writer.write([encodeGroupPage(this.pending)]),
      ref = written.blobs[0],
      first = this.pending[0],
      last = this.pending.at(-1);
    snapshotCheck(
      ref !== undefined && first !== undefined && last !== undefined,
      "Missing group-directory page",
    );
    const rows = this.pending.reduce((sum, group) => sum + group.rowCount, 0);
    this.pages.push({
      ref,
      firstRowId: first.firstRowId,
      lastRowId: last.lastRowId,
      groupCount: this.pending.length,
      rowCount: rows,
      liveRowCount: rows,
    });
    this.pending.length = 0;
  }
  async finish(lsn: number): Promise<TableRoot> {
    await this.flush();
    this.retained.take(1024);
    const index = await this.writer.write([encodeGroupIndex(this.pages)]),
      groups = index.blobs[0];
    snapshotCheck(groups !== undefined, "Missing native group index");
    let statistics: BlobRef | null = null;
    if (this.groups > 0) {
      const totals: ColumnTotals[] = this.totals
        .slice()
        .sort((a, b) => a.columnId - b.columnId)
        .map((total) => ({
          ...total,
          unbounded: total.values > 0,
          min: null,
          max: null,
        }));
      const written = await this.writer.write([
        encodeTableStatistics({ groupCount: this.groups, columns: totals }),
      ]);
      statistics = written.blobs[0] ?? null;
      snapshotCheck(statistics !== null, "Missing native statistics");
    }
    return {
      tableId: this.def.id,
      schemaVersion: this.def.schemaVersion,
      nextRowId: this.rows + 1,
      flushedThroughLsn: lsn,
      truncatedThroughLsn: 0,
      liveRowCount: this.rows,
      groups,
      groupCount: this.groups,
      staged: [],
      keyIndex: null,
      secondaryIndexes: [],
      statistics,
    };
  }
  close(): void {
    this.account.close();
  }
}

/** Whole-attempt admission: unwind all retained inputs before a cancellable retry at byte 0.
 * The target factory must use an already-funded owner, never queue memory admission itself. */
export async function loadSnapshot(
  input: ReplayableSnapshotInput,
  openTarget: () => Promise<SnapshotLoadTarget>,
  governor: MemoryGovernor,
  options: SnapshotLoadOptions = {},
): Promise<void> {
  let minimum = 1024;
  // O(1) scalar retry bookkeeping, included in the existing 512B attempt control charge.
  const prefix = new SnapshotSourcePrefix(input.byteLength);
  const retainedBytes = () => {
    const bytes = (input.retainedBytes?.(governor) ?? 0) + (options.retainedBytes?.() ?? 0);
    if (!Number.isSafeInteger(bytes) || bytes < 0)
      throw new TypeError("Invalid retained snapshot credit");
    return bytes;
  };
  for (;;) {
    const retained = retainedBytes();
    if (minimum + retained > governor.capBytes)
      throw new MemoryAdmissionError(
        "portable snapshot load",
        minimum + retained,
        governor.capBytes,
      );
    // Retained input (counted in `retained`) stays held through this wait. A load replaces the
    // database while no writing transaction is open: an owner holder chain.
    const chain = retained > 0 ? holderChain(governor, "portable snapshot load") : undefined;
    let grants: readonly Grant[];
    try {
      grants = await governor.admitGroup({
        label: "portable snapshot load",
        // What it keeps while it waits is that retained input, outside any grant it names.
        ...(chain === undefined
          ? {}
          : {
              holdsCredit: chain,
              holdings: () => ({
                grants: [],
                retainedInput: () =>
                  Math.max(0, retainedBytes() - (options.permanentBytes?.() ?? 0)),
              }),
            }),
        includesProgress: true,
        grants: [{ label: "snapshot complete step", minimumBytes: minimum, spillable: false }],
        ...(options.signal === undefined ? {} : { signal: options.signal }),
      });
    } finally {
      chain?.close();
    }
    const [grant] = grants;
    if (grant === undefined) throw new TypeError("Missing snapshot load grant");
    let shortfall: { bytes: number; required: number } | undefined;
    const budget: ByteBudget = {
      ordinarySource: () => grant,
      allocate(bytes) {
        const required = grant.allocated + bytes;
        if (required > grant.held) {
          shortfall = { bytes, required };
          return false;
        }
        if (!grant.allocate(bytes)) throw new TypeError("Lost snapshot step admission");
        return true;
      },
      free(bytes) {
        grant.free(bytes);
      },
    };
    let replay: SnapshotReplay | undefined;
    let control = false;
    try {
      if (!budget.allocate(512)) throw new SnapshotBudgetError(512);
      control = true;
      await prefix.verify(input, budget, options.signal);
      replay = new SnapshotReplay(input, budget, options.signal, prefix);
      await loadAttempt(replay, openTarget, budget, options, [grant]);
      return;
    } catch (error) {
      if (
        !(
          error instanceof SnapshotBudgetError ||
          error instanceof MemtableMemoryError ||
          error instanceof ParseBudgetError ||
          error instanceof ReadDeniedError
        ) ||
        shortfall?.bytes !== error.bytes
      )
        throw error;
      const required = shortfall.required;
      const retained = retainedBytes();
      if (required + retained > governor.capBytes)
        throw new MemoryAdmissionError(
          "portable snapshot load",
          required + retained,
          governor.capBytes,
        );
      // Round only inside the cap: rounding must not turn a fitting step into a 53200.
      const availableAfterUnwind = governor.capBytes - governor.usedBytes + grant.held;
      minimum = Math.max(
        required,
        Math.min(governor.capBytes - retained, availableAfterUnwind, minimum * 2),
      );
    } finally {
      try {
        await replay?.close();
      } finally {
        if (control) budget.free(512);
        grant.close();
      }
    }
    // No grant, input, target, pin or unpublished writer survives this admission boundary.
  }
}

/** One private, entirely discardable attempt. No input is retained by the retry wrapper. */
async function loadAttempt(
  input: AsyncIterable<Uint8Array>,
  openTarget: () => Promise<SnapshotLoadTarget>,
  budget: ByteBudget,
  options: SnapshotLoadOptions,
  // The load's own grant, held while `beforePublish` waits.
  kept: readonly Grant[],
): Promise<void> {
  const account = new SnapshotAccount(budget);
  let reader: SnapshotStreamReader | undefined,
    target: SnapshotLoadTarget | undefined,
    writer: ExtentWriter | undefined,
    scratchWriter: ExtentWriter | undefined,
    native: SnapshotNativeBuilder | undefined,
    indexes: SnapshotIndexes | undefined,
    fts: SnapshotFtsBuilder | undefined,
    tableCheck: SnapshotTableCheckEvaluator | undefined,
    table: NativeTable | undefined,
    list: ExtentListKeeper | undefined,
    additions: CapturedWriterExtents | undefined;
  let listPrepared = false,
    oldCharge = 0;
  let failed = false;
  const staged: SnapshotStagedColumn[] = [];
  let current: SnapshotStagedColumn | undefined;
  try {
    reader = await SnapshotStreamReader.open(input, budget, options);
    account.take(65536);
    const record = new Uint8Array(64),
      catalogParts: Uint8Array[] = [],
      tables: TableRoot[] = [];
    let catalogLength = 0,
      catalog: Catalog | undefined,
      catalogReady = false,
      horizons: readonly SnapshotHorizon[] = [],
      tableIndex = 0,
      columnIndex = 0,
      old: ManifestRoot | null = null,
      lsn = 0,
      sequence = 0,
      blockRows = 0;
    for await (const frame of reader.frames()) {
      await snapshotPace(options);
      const payload = frame.payload;
      if (frame.kind === SnapshotKind.catalogPart) {
        snapshotCheck(
          Number.isSafeInteger(catalogLength + payload.length),
          "Portable catalog length exceeds u53",
        );
        account.take(payload.length + 128);
        catalogParts.push(payload.slice());
        catalogLength += payload.length;
      } else if (frame.kind === SnapshotKind.catalogEnd) {
        account.take(catalogLength);
        let catalogBytes: Uint8Array | undefined = new Uint8Array(catalogLength);
        let at = 0;
        for (const part of catalogParts) {
          catalogBytes.set(part, at);
          at += part.length;
        }
        try {
          const decoded = decodeSnapshotCatalog(catalogBytes, account);
          catalog = decoded.value.catalog;
          horizons = decoded.value.horizons;
        } catch (error) {
          if (error instanceof UnsupportedCatalogError) throw new SnapshotScopeError(error.message);
          if (error instanceof StoreCorruptionError || error instanceof DurableFormatError)
            throw new SnapshotFormatError(error.message);
          throw error;
        }
        validateSnapshotScope(catalog, {
          requireLoadCapabilities: true,
          ...(options.checkValidator === undefined
            ? {}
            : { checkValidator: options.checkValidator }),
          ...(options.ftsRenderer === undefined ? {} : { ftsRenderer: options.ftsRenderer }),
        });
        options.checkValidator?.validateCatalog?.(catalog);
        catalogReady = true;
        catalogBytes = undefined;
        account.free(catalogLength * 2 + catalogParts.length * 128);
        catalogParts.length = 0; // only the decoded catalog/horizon graph survives target open
        // Prove the publication step fits before acquiring the owner. Its scratch is not
        // allocated until publication, so it need not overlap temporary extent-list encoding.
        account.take(4 * 1024 * 1024);
        account.free(4 * 1024 * 1024);
        target = await openTarget();
        snapshotCheck(
          target.empty || options.replace === true,
          "Snapshot target is not empty; replacement must be explicit",
        );
        snapshotCheck(
          Number.isSafeInteger(target.currentLsn) &&
            target.currentLsn >= 0 &&
            target.currentLsn < MAX_LSN,
          "Invalid or exhausted target LSN",
        );
        if (target.space.root !== null) {
          const parsed = decodeManifestRoot(target.space.root, budget);
          old = parsed.value;
          oldCharge = parsed.charge;
        }
        snapshotCheck(
          old === null || target.currentLsn >= old.globalLsn,
          "Target LSN precedes its durable root",
        );
        lsn = target.currentLsn + 1;
        sequence = (old?.sequence ?? 0) + 1;
        writer = target.space.beginWrite("snapshot native generation", {
          budget,
          ownershipBudget: budget,
        });
        scratchWriter = target.space.beginWrite("snapshot verified portable staging", {
          budget,
          ownershipBudget: budget,
        });
        native = new SnapshotNativeBuilder(writer, target.space, budget, account);
        indexes = new SnapshotIndexes(
          catalog,
          target.space,
          writer,
          scratchWriter,
          budget,
          options,
        );
        if (catalog.fts.length > 0)
          fts = new SnapshotFtsBuilder(
            catalog,
            target.space,
            writer,
            budget,
            options,
            options.ftsRenderer ?? null,
          );
      } else if (frame.kind === SnapshotKind.tableBegin) {
        snapshotCheck(
          catalog !== undefined && writer !== undefined && table === undefined,
          "Table outside catalog/load scope",
        );
        const def = catalog.tables[tableIndex++];
        snapshotCheck(
          def?.id === snapshotU53(payload, 0) &&
            def.schemaVersion === snapshotU53(payload, 8) &&
            def.columns.length === snapshotU53(payload, 16),
          "Table/catalog identity mismatch",
        );
        table = new NativeTable(def, writer, budget, options, account);
        if (def.checks.length > 0) {
          if (options.checkValidator === undefined)
            throw new SnapshotScopeError(
              "Portable snapshot CHECK validation requires a checkValidator",
            );
          tableCheck = options.checkValidator.prepare(catalog, def, budget, options);
        }
        columnIndex = 0;
      } else if (frame.kind === SnapshotKind.columnBegin) {
        snapshotCheck(
          table !== undefined && scratchWriter !== undefined && current === undefined,
          "Column outside native table",
        );
        const columnId = snapshotU53(payload, 8),
          def = table.def.columns.find((column) => column.id === columnId);
        snapshotCheck(def !== undefined, "Portable column absent from catalog");
        // Ascending IDs are checked by the container. Complete block membership is checked here.
        snapshotCheck(
          staged.every((column) => column.column.id !== columnId),
          "Duplicate portable catalog column",
        );
        snapshotCheck(
          snapshotU53(payload, 24) === table.rows,
          "Portable row offset disagrees with native table",
        );
        blockRows = snapshotU53(payload, 32);
        current = new SnapshotStagedColumn(
          def,
          blockRows,
          snapshotU53(payload, 40),
          scratchWriter,
          budget,
          options,
          options.inlineStaging !== false,
        );
        staged.push(current);
        columnIndex++;
      } else if (frame.kind === SnapshotKind.columnPart) {
        snapshotCheck(current !== undefined, "Portable bytes outside column");
        await current.append(payload);
      } else if (frame.kind === SnapshotKind.columnEnd) {
        snapshotCheck(
          current !== undefined &&
            target !== undefined &&
            table !== undefined &&
            native !== undefined,
          "Incomplete native column",
        );
        await current.finish(target.space, record);
        current = undefined;
        if (columnIndex === table.def.columns.length) {
          snapshotCheck(indexes !== undefined, "Missing native index builder");
          if (tableCheck !== undefined)
            await checkStagedBlock(
              table.def,
              staged,
              blockRows,
              target.space,
              tableCheck,
              budget,
              options,
            );
          await indexes.append(table.def.id, staged, table.rows + 1);
          await fts?.append(table.def, staged, blockRows, table.rows + 1);
          for (let from = 0; from < blockRows;) {
            const to = snapshotBlockEnd(staged, from, blockRows);
            const group = await native.group(staged, from, to, table.rows + 1, table.groups + 1);
            try {
              await table.add(group.group, staged, from, to, group.chunks);
            } finally {
              group.release();
            }
            from = to;
          }
          for (const column of staged) await column.discard();
          staged.length = 0;
          columnIndex = 0;
        }
      } else if (frame.kind === SnapshotKind.tableEnd) {
        snapshotCheck(
          table !== undefined &&
            native !== undefined &&
            current === undefined &&
            staged.length === 0,
          "Incomplete native table",
        );
        const expected = snapshotU53(payload, 0);
        if (table.def.columns.length === 0)
          for (let from = 0; from < expected; from += 256) {
            const count = Math.min(256, expected - from);
            tableCheck?.checkBatch({ length: count, columns: [], selection: null });
            const group = await native.group([], 0, count, table.rows + 1, table.groups + 1);
            try {
              await table.add(group.group, [], 0, 0, group.chunks);
            } finally {
              group.release();
            }
          }
        snapshotCheck(table.rows === expected, "Native/portable table counts disagree");
        account.take(2048 + table.def.columns.length * 64);
        snapshotCheck(indexes !== undefined, "Missing native indexes");
        tables.push({ ...(await table.finish(lsn)), ...(await indexes.finishTable(table.def.id)) });
        tableCheck?.close();
        tableCheck = undefined;
        table.close();
        table = undefined;
      }
    }
    // Exiting the iterator proves footer, every rolling/body CRC, counts AND physical EOF.
    snapshotCheck(
      target !== undefined &&
        writer !== undefined &&
        scratchWriter !== undefined &&
        catalog !== undefined &&
        catalogReady &&
        table === undefined &&
        tableIndex === catalog.tables.length,
      "Incomplete native snapshot generation",
    );
    snapshotCheck(indexes !== undefined, "Missing native index validation");
    await indexes.validate();
    const ftsCheckpoint = (await fts?.finish(lsn)) ?? null;
    await scratchWriter.abort();
    const catalogRef = await writeCatalogStorage(writer, catalog, budget, options.signal);
    list = new ExtentListKeeper([], { reader: target.space, budget, ...options });
    additions = await captureWriterExtents(writer, budget, options);
    const prepared = await list.prepare(1, { ...additions, released: [], writer });
    listPrepared = true;
    const root: ManifestRoot = {
      formatVersion: MANIFEST_FORMAT_VERSION,
      databaseId:
        old === null ? freshDatabaseIdentity(budget) : nextDatabaseIdentity(old.databaseId),
      sequence,
      epoch: target.epoch,
      log: { salt: ((old?.log.salt ?? 0) + 1) >>> 0, firstLsn: lsn + 1, rootSequence: sequence },
      globalLsn: lsn,
      catalogVersion: catalog.version,
      catalog: catalogRef,
      nextTableId: catalog.counters.nextTableId,
      sequences: horizons,
      tables,
      clients: [],
      fts: { checkpoint: ftsCheckpoint, staged: null },
      extentList: prepared.list,
    };
    account.take(4 * 1024 * 1024);
    const rootBytes = encodeManifestRoot(root);
    await snapshotPace(options);
    await options.beforePublish?.(rootBytes.length, kept);
    await target.space.publish(rootBytes, {
      writers: [writer],
      retired: [],
      retireCurrentRoot: true,
      list: prepared.list,
      budget,
      // `durableWrite` among them.
      ...options,
    });
    target.changes?.replace(lsn);
    list.commit(1, sequence);
    listPrepared = false;
  } catch (error) {
    failed = true;
    if (
      writer?.state === "indeterminate" &&
      (error instanceof SnapshotBudgetError ||
        error instanceof ReadDeniedError ||
        error instanceof ParseBudgetError)
    )
      throw new SnapshotScopeError(
        "Indeterminate publication: reopen target before retrying snapshot load",
      );
    if (writer?.state === "open") await writer.abort().catch(() => undefined);
    if (scratchWriter?.state === "open") await scratchWriter.abort().catch(() => undefined);
    throw error;
  } finally {
    try {
      reader?.close();
      tableCheck?.close();
      fts?.close();
      indexes?.close();
      native?.close();
      table?.close();
      for (const column of staged) column.close();
      if (listPrepared) list?.abort(1);
      list?.close();
    } finally {
      try {
        await additions?.release().catch((error: unknown) => {
          if (!failed) throw error;
        });
      } finally {
        account.close();
        if (oldCharge !== 0) budget.free(oldCharge);
        await closeLoadTarget(target, failed);
      }
    }
  }
}

async function closeLoadTarget(
  target: SnapshotLoadTarget | undefined,
  failed: boolean,
): Promise<void> {
  try {
    await target?.close();
  } catch (error) {
    if (!failed) throw error;
  }
}
