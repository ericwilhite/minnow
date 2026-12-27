# Public-contract and format decisions

These decisions freeze Minnow 1.0's public value representations, storage layout, and ownership
contracts. Each item names the code that implements it. Once 1.0 ships, stored formats may not
change without ordinary-open upgrade coverage (see `AGENTS.md`).

## D1. TIMESTAMP and TIMESTAMPTZ values: ISO 8601 text

**Storage** (`temporal.ts`):

- int64 µs since 2000-01-01T00:00:00Z, PostgreSQL's epoch, so PostgreSQL's whole range is exact:
  4714-11-24 BC to 294276-12-31.
- `-infinity` and `infinity` are INT64 min and max.
- Values with either sentinel never use the f64 fast path. That path covers about 1715–2285.

**Row value:**

| Type        | Example                       |
| ----------- | ----------------------------- |
| TIMESTAMPTZ | `2024-01-02T03:04:05.123456Z` |
| TIMESTAMP   | `2024-01-02T03:04:05.123456`  |

- Always exactly six fraction digits.
- Years are astronomical (`0000` is 1 BC). Years outside 0000–9999 use ISO's expanded form:
  `+012345-…`, `-004713-…`.
- Infinities are the text `infinity` and `-infinity`.
- TIMESTAMPTZ is an instant shown in UTC; the session time zone is always UTC. TIMESTAMP is a
  wall-clock time with no zone. A cast between them keeps the stored µs.
- Text in years 0000–9999 sorts as the values do.

**Inputs:**

- ISO text or PostgreSQL text (`2024-01-02 03:04:05.5+00`).
- JS `Date`, exact to the millisecond.

**Helpers:** `parseTimestamp`, `formatTimestamp`, `timestampFromDate`, and
`unixMillisFromTimestamp`. Callers can pass the text directly to `Temporal.Instant.from` and
`Temporal.PlainDateTime.from`.

**Columnar accessor:** a discriminated descriptor, never a bare typed-array union:

```ts
type ColumnView =
  | { kind: "timestamp"; zoned: boolean; unit: "microseconds"; epoch: "2000-01-01T00:00:00Z";
      repr: "safe"; values: Float64Array; validity: Uint8Array | null }
  | { kind: "timestamp"; zoned: boolean; unit: "microseconds"; epoch: "2000-01-01T00:00:00Z";
      repr: "int64"; values: BigInt64Array; validity: Uint8Array | null }
  | { kind: "date"; unit: "days"; epoch: "2000-01-01"; values: Int32Array; validity: Uint8Array | null }
  | { kind: "int64"; repr: "safe" | "int64"; values: Float64Array | BigInt64Array; … }
  | …;
```

When a timestamp column holds an infinity, its view is `repr: "int64"`.

## D2. BIGINT values: always `bigint`

- BIGINT/INT8 columns and int64 results are always `bigint`, with no `number | bigint` union.
  - `column.bigint()` infers `bigint`.
  - Parameters for int8 positions accept `bigint`, or a safe-integer `number`. An unsafe `number`
    is refused: it was already rounded.
- **SUM(bigint)** returns `bigint`, exactly (JS bigint has arbitrary precision; PostgreSQL returns
  NUMERIC).
- **COUNT** returns `number`. This is documented: counts are bounded by the rows the engine holds,
  far below 2^53.
- **SUM(int2/int4)** returns `number`, exact or `RangeError`.
  - PostgreSQL returns int8 here.
  - This can actually happen: about 4.2M INT4 values near the maximum pass 2^53. The error message
    suggests `SUM(x::bigint)`.
- **The columnar accessor** is the `int64` descriptor above: `repr: "safe"` gives a
  `Float64Array`, proven exact; otherwise a `BigInt64Array`.

## Other decisions

| #   | Decision                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | Frozen by                                                             |
| --- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------- |
| C1  | DATE is PostgreSQL text: `2024-02-29`, `0044-03-15 BC`, `10000-01-01` (5+ digit years as PostgreSQL prints them), `infinity` / `-infinity`. Stored as int32 days since 2000-01-01, finite range 4714-11-24 BC to 5874897-12-31; the columnar view is `Int32Array` days.                                                                                                                                                                                                                                                                                                                                                                                                                                                                             | `temporal.ts`                                                         |
| C2  | NUMERIC is exact text, including `NaN`, `Infinity` and `-Infinity` (PostgreSQL 14+), which are stored in the `specials` side array. Coefficients are int64-family, then int128 limbs, then `bigint[]`. A vector has one uniform scale ≥ 0, or a scale per slot when values differ; that scale is PostgreSQL's display scale. Coefficients are never rescaled to a shared maximum, and kernels partition by scale (`exec/agg/states.ts`). A declared negative scale rounds on write.                                                                                                                                                                                                                                                                 | `vector/vector.ts`, `vector/int128.ts`, `keys/key-encoding.ts`        |
| C3  | TIME and INTERVAL are PostgreSQL text. INTERVAL equality and order use the normalized span (`1 mon` = `30 days`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | `keys/key-encoding.ts`                                                |
| C4  | DATE and TIMESTAMP infinities are the int min/max sentinels, reserved and excluded from the f64 proof.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              | `temporal.ts`                                                         |
| C5  | SMALLINT and INTEGER have PostgreSQL ranges. Declared widths are mandatory before lowering (`requireDeclaredWidths`), and the SQL front end records declared type names (`recordDeclaredTypes`).                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    | `types.ts`, `engine/query.ts`                                         |
| C6  | REAL is float32: `Float32Array` storage, computed in f64, with `Math.fround` at REAL type boundaries.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               | `types.ts`, `vector/vector.ts`                                        |
| C7  | The key encoding is byte-level and frozen, with golden vectors and generated order/equality/hash tests over every encodable type. Equality keys (persisted) and sort keys (query time) are separate. Persisted index keys are scalar only: indexes on arrays and JSON/JSONB are refused at DDL (`UnindexableTypeError`), and those types compare by walking the stored values (`exec/kernels/structural-order.ts`: JSONB numbers compare numerically, `1` = `1.0`; arrays compare elements first) and group by an equality key of one query (`keys/structural-key.ts`). An enum index is equality-only (keyed by label, since inserting a label changes ranks), so range predicates on enums never use it; ORDER BY enum uses the declaration rank. | `keys/key-encoding.ts`, `keys/structural-key.ts`                      |
| C8  | The default text order is byte order (code point order, PostgreSQL's C collation). Unlike JS UTF-16 order (where `U+FFFF < U+1F600` is false), code-point order puts `U+FFFF` before `U+1F600`. An explicit ICU `COLLATE` sorts by query-wide ranks from `Intl.Collator` when the distinct values fit the grant, and otherwise by an external comparison sort. That rare path may decode to JS strings (the one documented exception, charged via `stringBytes`). Ties break by bytes, so peers and equality are byte equality (PostgreSQL's deterministic collations).                                                                                                                                                                             | `vector/varlen.ts`, `ir/ir.ts`                                        |
| C9  | An array is stored as one reversible binary value per row (`vector/array-value.ts`): element tag, dimensions with lower bounds, a null bitmap, then each element in a lossless form (interval months, days and µs separately; NUMERIC with its display scale; text, bytes and enum as bytes). Equal arrays can differ in bytes, so ordering and equality walk the elements (PostgreSQL's array_cmp: elements first, then element count, dimensions, lower bounds). Arrays cannot be indexed. Elements: every scalar type except JSON.                                                                                                                                                                                                               | `vector/array-value.ts`, `exec/kernels/structural-order.ts`           |
| C10 | JSONB is stored in PostgreSQL's canonical key order (keys by length, then bytes; last duplicate kept) and renders PostgreSQL's text (`": "` and `", "` separators). JSON keeps its text verbatim.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   | `exec/kernels/jsonb-canonical.ts`, `exec/kernels/structural-order.ts` |
| C11 | PostgreSQL result types: AVG of integer or NUMERIC inputs returns NUMERIC with PostgreSQL's division scale; AVG of float inputs returns float64. Integer window and grouped AVG share the exact-sum finish.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                         | `lower/`, `exec/`                                                     |
| C12 | Arbitrary-version reads (`options.version`) are dropped. A read pins one root plus that moment's memtable views for one query or read transaction. Pins live in memory, and a client's pins drop when its Web Lock is released. Space is reusable only when neither the current nor the previous durable root reaches it and no pin does (two generations).                                                                                                                                                                                                                                                                                                                                                                                         | `format/manifest.ts`                                                  |
| C13 | Exactly-once request handling uses a bounded request ledger rather than a single last-sequence watermark.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | `format/ledger.ts`                                                    |

## Startup reads the roots' extent lists, not the group roots

- **What.** Each published root references a paged, offset-sorted list of the exact extents it
  reaches (`storage/extent-list.ts`): pages of up to 4,096 extents, each a blob, named in the
  root with its first offset and count. The list names every extent the root reaches except the
  ones its own pages live in, which the root names directly. Startup reads the current and
  previous roots' lists (`listedExtents` as `OpenSpaceOptions.reachable`) and never a group root;
  the audit, and the open in test builds (`verifyAtOpen`), compare them with the full walk
  (`OpenSpaceOptions.walk`), and a difference is `StoreCorruptionError`.
- **Kept incrementally.** The write path's extent-delta sink (`ExtentListKeeper`) rewrites only
  the pages a publication's delta touches, through the publication's own writer, shares the rest
  by reference, and retires replaced page extents in the same publication (the two-generation hold
  applies, as to `released`). Prepared lists are provisional until `commit`, dropped on `abort`,
  and the keeper is rebuilt from the durable root's list at every open.
- **Stored format.** The root carries `extentList` (`format/manifest.ts`; the codec checks page
  order and counts). Pre-release development roots are refused at open rather than upgraded, and
  0.x data is refused without mutation. Once 1.0 ships, `AGENTS.md`'s upgrade rules apply to every
  format change.

## Ownership protocol facts

- **Acquisition.** The owner takes the Web Lock `minnow:<db>`, then opens its sync handles with
  bounded backoff, treating `NoModificationAllowedError` and `InvalidStateError` as busy
  (`storage/fence.ts` `acquireFenced`).
  - If the lock is stolen (`AbortError`), the owner closes its handles at once.
  - A frozen owner blocks takeover until it thaws or is discarded. A successor reports
    `OwnerUnresponsiveError`.
- **IndexedDB.** It is a second implementation of the same contract, needed for Safari and Firefox
  private browsing, which have no OPFS.
  - Its fence is the Web Lock plus an epoch record checked inside every transaction.
  - It stores ArrayBuffers, never Blobs.
- **Client liveness.** A client holds its Web Lock only while it has snapshot pins or requests in
  flight. A permanent lock costs bfcache on Firefox, and Safari drops locks on bfcache.
  - Releasing the lock drops the client's pins.
  - A client returning from bfcache expects "snapshot gone" and registers again.
- **Step-down.** The owner steps down on `freeze` and `pagehide`, and on `hidden` only on mobile.
  - In `pagehide`, the owner's page flushes and terminates its owner worker, which matters for
    Safari bfcache.
  - The owner does not step down on every visibility change.
  - **Before terminating its worker, the owner stops starting storage work, lets what is in
    flight finish, closes its session, and awaits `lease.release()`.** WebKit leaves IndexedDB
    blocked for the rest of the browser session when a worker is terminated with two independent
    chains of IndexedDB transactions in flight on its connection. Closing the connection just
    before the kill does not prevent it; letting in-flight transactions finish first does. The
    IndexedDB backend's `release()` refuses new transactions, waits up to 500 ms for those in
    flight, aborts any still running and waits for their abort events (an aborted strict commit
    fails as not durable), closes the connection, and only then releases the lock, reporting how
    many transactions drained and how many it aborted. Every acquisition opens its own connection so
    releasing a stolen lease never closes its successor's; a shared connection object still has one
    chain. If an aborted transaction never settles within 1 s more, `release()` closes, releases
    the lock anyway, and rejects with `ReleaseUnsettledError` (and those transactions' operations
    reject with it too, so an unsettled strict commit is never acknowledged); the owner host logs,
    terminates, and surfaces a reload recommendation.
  - **Storage that stops answering.** WebKit's IndexedDB sometimes gives no event any more, for one
    transaction or for the rest of the browser session. The IndexedDB backend gives its connection
    up after 30 s in which operations were pending and none showed a sign of life
    (`silence.ts`). Each event restarts the count, and so does a pause of the worker.
    Everything that waited fails with `StorageUnresponsiveError`, and the lease is released.
    - 30 s is far above the slowest commit on a busy disk, and a person still waits that long.
    - A transaction that ends later cannot do harm: a write that overlaps it waits for it, and the
      next owner's epoch refuses every transaction of the old one that starts after it.
    - OPFS access handle calls block the worker and cannot be watched from inside. The page's own
      watch on a silent owner covers them.
  - **Abrupt worker kills:** a worker can still die without a step-down (unload, crash, OOM), so
    the IndexedDB backend runs every transaction of its connection through one serialized chain
    (`serializeTransactions`, the default everywhere). In WebKit kill campaigns, a single chain
    never wedged IndexedDB (0 of 100 abrupt kills).
- **Files.**
  - A few long-lived files (log, data, two root slots, spill, epoch), opened at acquisition and
    kept open.
  - Space is reused inside them; only a free tail is truncated.
  - Never create or delete files per object: quota is not returned on truncate (Chromium, WebKit),
    and WebKit's IndexedDB cannot reuse space freed by deleting OPFS files.
- **WebKit.** A busy tab delays its worker's async OPFS calls and incoming messages; reads and
  writes on an open sync handle are not delayed. The owner keeps its hot path on open handles.
- **Targets.**
  - Cross-tab round trip: ~55–65 µs Chromium, ~140 µs Firefox, ~280 µs WebKit (p95 520 µs).
  - `flush()`: one real disk flush, 3.4–4.7 ms on every engine. Group commit stays essential.

## Storage and recovery invariants

1. **IndexedDB is required.** Safari and Firefox private browsing have no OPFS, so the store
   contract is async and its fence is pluggable.
2. **Extents in one data space, not per-object pages or files.** Space is reused in place. Reads
   are batched ranges that the store coalesces.
3. **Commit frames carry delete keys for every index.** Insert keys are derived from the inserted
   columns.
4. **The log is recycled only when it is covered.** The root that switches salt must checkpoint
   global state and every table through the old log's end. Recycling on every memtable flush is
   unsafe with several tables sharing one log.
5. **DDL and sequences are logged.** A transaction is an ordered list of effects, replayed in
   order against a global checkpoint. A checkpoint that covers a schema change of a table also
   covers that table's rows through it (`format/replay.ts`).
6. **Exactly-once uses a bounded ledger of outcomes.** A last-sequence watermark is not enough
   (`format/ledger.ts`).
7. **Lying flush.** Every acknowledged group except the newest is protected against a cleanly
   truncated log body; such loss is detected through the acknowledged boundary and the root's
   coverage.
   - A write-back cache lost in order can silently drop a suffix of groups. No format can detect
     that without a durable witness outside the device.
   - The log never reorders or invents a group, and a rolled-back root is detected.
   - `format/recovery-sweep.test.ts` ("lying flush") demonstrates this.
8. **ICU collations use ranks, not sort-key bytes.** JavaScript has no sort-key API (C8).

## ROUND overloads

Minnow follows PostgreSQL's `ROUND` overload table: `round(float8)`, `round(numeric)`, or
`round(numeric, int4)`. The 0.x extension `round(float8, int4)` is refused; callers must cast to
`NUMERIC` when specifying a scale. Authority:
https://www.postgresql.org/docs/18/functions-math.html.

## Durable format registry and mixed-version fencing

`durable-format.ts` is the canonical registry of durable wire identities (currently
`DURABLE_READER_VERSION = 17`, `DURABLE_WRITER_VERSION = 17`, `MANIFEST_FORMAT_VERSION = 19`).
Root slots carry a checksummed pre-fence capability barrier (minimum reader, minimum writer, and
manifest version) checked before native file creation or any epoch update. Unknown intact formats
refuse rather than recovering as empty, and raw inner codecs inherit explicit versioned parents.
Overflow-capable index runs are explicitly discriminated inside the manifest format while short-key
data blocks keep their exact bytes.

Changed primary keys are stored in one built-in table (id `0x7fffff00`, `format/built-in-tables.ts`,
constants in `DURABLE_CODECS.keyForwards`), which has no catalog entry of its own. It exists from the
first change of a key. Row 0 is a ledger: the last ordinal
given, how far clean-up has been, and the last ordinal whose forward is gone (a subscriber that
stopped before that one starts over). Every other row is one forward, and the byte after the table
id in `fromRef` says which kind:

| Kind | Name   | `fromRef` holds                      | Read by                            |
| ---- | ------ | ------------------------------------ | ---------------------------------- |
| 0    | key    | the encoded key (up to 200 bytes)    | lookups and the key change stream  |
| 1    | digest | SHA-256 of a longer key              | the same; the full key is compared |
| 2    | spent  | the ordinal; a row took the key back | the key change stream only         |

A key that a row took back is not followed any more, but a subscriber that was away must still be
told of the change, so its forward stays as spent until it expires. Clean-up treats all kinds
alike. A kind that this build does not know is corruption: the read fails and `checkIntegrity`
names it. A new kind needs a new reader version.

The 1.0 release starts a new stored-format chain and refuses 0.x data without mutation rather than
converting it. From the first released 1.0 format onward, every incompatible format bump requires
registered ordinary-open/load upgrade coverage (`AGENTS.md`).
