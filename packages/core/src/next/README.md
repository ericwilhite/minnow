# `next/`: the rebuild core (unreleased)

This is the storage core and executor that replace the current engine. The plan is in `PROPOSAL.md`,
sections "Architecture" and "Wide and large analytics".

Nothing here ships yet:

- No package entry point imports it.
- `package.json` `files` excludes `dist/next/**`.
- `tree-shaking.test.ts` and `scripts/package-shape.test.ts` prove both.

Public-contract decisions are in [`DECISIONS.md`](./DECISIONS.md).

The optional resident three-dimension star lookup path preserves the native join
transition order. It requires three single-key inner joins to enforced dimension
primary keys, direct text group keys, COUNT(*) and one direct float8 SUM. Local
dictionaries use the existing charged query-wide IDs. It traverses fact keys once,
stages each C-surviving payload once with charged A/B query-ID sidecars, and links
bounded row-ID buckets after A is known. Source barriers remain C, facts, A, B;
each B prefix reaches the existing aggregate before its next source read. This
preserves demanded source and transition errors, as well as native SUM bits. Pending
jobs retain their owner grant through cancellation settlement. Exact domain proofs
bound all arrays; sparse domains and
unsupported shapes retain native joins. Ordinary-owner normalized literals and explicit
plain TEXT bindings can use this exact three-lookup route: at most four slots, each NULL or at most
1024 UTF-16 units without NUL. The shared binder sizes them before optional domain
proofs; invalid or unsupported bindings retain the original bind/error demand. The
complete strategy decision includes every parameter and progress slot. The complete original admission still
applies, including cancellable waits and spill fallback. No smaller cap is claimed.

### Count-only text membership

Scalar byte `COUNT(DISTINCT)` can represent one byte prefix of at most 16 bytes followed by
canonical decimal suffixes using exact paged bitmaps. The first demanded non-NULL
value selects the representation. Each observed 4096-value page costs 512 bytes;
the optional policy permits at most 128 KiB of bits. Leading zeros, other prefixes
and larger suffixes retain ordinary byte membership. Local dictionary codes are
resolved through their own entries. Checkpoints write every original key exactly,
so replay preserves membership before continuing the input. Growth certificates
include page metadata and the actual half-full byte-table growth boundary.

## Module map

| Module        | Owner track                      | What it is                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| ------------- | -------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `types.ts`    | contracts                        | Physical types; the one SQL → physical mapping; declared widths are mandatory; column statistics types shared by format and exec                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `errors.ts`   | contracts                        | Errors shared across tracks: `OwnerUnresponsiveError`, `RequestExpiredError`, `SessionLostError`                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `temporal.ts` | contracts                        | DATE/TIMESTAMP on PostgreSQL's 2000 epoch; infinities; ISO text                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `hash/`       | contracts                        | xxHash32, the only checksum                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `vector/`     | contracts → executor             | Batches (byte-bounded), vectors, validity, exact int64, int128 decimals, UTF-8 builder under a grant, locators                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `storage/`    | storage                          | Backend contract (lock + async fence open, async mutations), file store, simulated disk with crash model, the storage kit (conformance + durability sweep); the extent space (`extents.ts`: allocation, writer lifecycle, publish, pins and reclaim, the verified page cache) and its implementation (`space.ts`, `page-cache.ts`), the in-memory backend (`memory-store.ts`), free map, read coalescing, OPFS backend                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `keys/`       | contracts → executor, key index  | Memcomparable key encoding: reusable writer, batched encoder over vectors, indexable-type rules                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `format/`     | format, write path               | Log frames and multipart transactions, header slots, recovery scans, replay rules, request ledger, manifest types and codecs (root, paged group directory, group root), parsed-blob cache, metadata reader, reachability walk                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| `page/`       | format                           | Page codecs, page directory and statistics, streaming group writer, chunk reader (ChunkPages), inflated-page cache                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| `spill/`      | executor (OPFS service: storage) | Spill contract (one long-lived scratch file, batching charged to the operator's budget); in-memory double                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                       |
| `memory/`     | executor                         | Memory governor: admission, progress loans, held vs allocated bytes (reference implementation)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `exec/`       | executor                         | Query factory (`create.ts`, contract `executor.ts`), result frames (`result.ts`), scans (`scan.ts` contract, `table-scan.ts`, `memory-scan.ts`, `column-target.ts`, the pushdown seam `pushdown.ts`), table rules (`rules.ts`), push driver (`pipeline.ts`), fetcher (`fetch.ts`), expression kernels (`kernels/`), filter and project (`filter.ts`), aggregation (`agg/`), comparators, decimal SUM; heavy operators (track B7): hash join (`join*.ts`), sort / top-N / per-group top-k (`sort*.ts`), windows (`window*.ts`), column store (`column-store.ts`), spill pages (`spill-pages.ts`) and the spill pool (`spill-pool.ts`) shared by join, sort and aggregation spill                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `ir/`         | lowering, executor               | Operator IR (`ir.ts`); scalar function and operator table (`functions.ts`); table rules in IR form (`rules.ts`); executor costs the planner reads (`costs.ts`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                  |
| `access/`     | write path + key index           | Storage access contracts the write path implements: snapshots and segments, catalog, key-index probes and ranges, `modify` (rows, conflicts, RETURNING), transactions, group commit, sequences, delivery                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `testing/`    | all                              | Real-storage SQL differential adapter (`storage-core.ts`) over the query factory and write path; explicit protocol stand-ins (`owner-standins.ts`) for tests that need synthetic scheduling or persistence, an in-memory Web Locks for election tests (`fake-locks.ts`); the registry of intended divergences from the current engine (R21, `divergences.ts`); the write path's generated differential against PostgreSQL and the current engine                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| `write/`      | write path + key index           | Implements `access/`: catalog and DDL, memtables (chunked columns, key deltas, deletions; memory charged before allocation, backpressure across tables), transactions with an undo log, modify and constraint checks, log appender and group commit, commit-body codec, flush to column groups and index runs, background index run merges (`merge.ts`: levels of fan-in 8, streamed, task-yield slices, published under the lock flushes share; writers wait only past 24 level-0 runs), log recycling past 8 MiB (the writer slot, every table flushed through the cut, a root naming a new incarnation, then the reset; frames appended meanwhile go to the new log), re-point, recovery (`openWritePath`), sequences; manifests through `format/`'s codecs (paged group directory) and metadata reader, per-table planning statistics stored with the root at every publish (an open reads one blob per table, never a group root), the resident group directory held as shared immutable typed-array chunks (charged exactly, refcounted by the generations that hold them; an append copies one chunk), each root charged until its last reader closes, on a grant of their own. Tested by a crash sweep over every simulated-disk step (and by the generated differential in `testing/`) |
| `lower/`      | planner lowering                 | `Lowerer` (`lowerer.ts` contract, `create.ts`): front-end passes over the catalog, typing (`coerce.ts`, `expressions.ts`), queries (`query.ts`), FROM clauses, join order and subqueries (`from.ts`), access paths (`access-path.ts`), conditions moved toward the tables (`filter-pushdown.ts`), the LIMIT below joins (`page-first.ts`), pages an index has in order (`ordered-page.ts`), the newest rows of each key (`key-ends.ts`), index reads without the columns only their condition used (`narrow-reads.ts`), nearest-row joins (`nearest-rows.ts`), OR joins (`either-joins.ts`), the spellings of a type's equal values (`column-spelling.ts`), windows (`windows.ts`), plan building (`plan.ts`), DML and MERGE (`modify.ts`), DDL, table rules, result descriptors; an in-memory catalog; front-end inventory (`INVENTORY.md`)                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `owner/`      | ownership                        | Owner/client protocol (`protocol.ts`), wire payloads (re-exported from exec) and stream dictionaries (`frame.ts`), ledger routing (`outcomes.ts`), wire errors (`errors.ts`), client sequencing (`sequence.ts`), election, liveness and step-down (`election.ts`), public client API (`api.ts`), engine boundary and idle-transaction timer (`engine.ts`), planner port (`planner.ts`), the composed engine (`compose.ts`), the protocol server (`server.ts`) and client (`client.ts`), the owner worker runtime (`host.ts`), the port broker (`broker.ts`), the client-side election and lifecycle (`connector.ts`), Web Locks (`web-locks.ts`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |

JSON extraction (`->`, `->>`) uses typed scalar kernels in a resumable project/filter frame.
Raw JSON prepays an input-sized workspace and retains its spelling. JSONB text casts and
extraction preserve exact decimal scale, PostgreSQL key ordering and last-duplicate semantics.
Expanding expressions (`||`, casts to TEXT, JSON constructors) have two plans, chosen for each
execution from the widths of the values it reads (`exec/expansion.ts`): small known widths run in
the ordinary batch operators, wide or unknown ones in the spooled phase described next. A phase
must bound a JSON document before it parses it, so a document computed from other values
(`('{"a":' || x || '}')::jsonb`) always runs in the batch operators and grows with its value.
Extraction and `text::json` make the same choice, although their output cannot expand. When the
only values without a width bound come out of a JSON, array or text aggregate, a third plan spools
what reads the aggregate and still runs what is below it in batches (`sitesUnderAggregates`).
A JSON kernel (`exec/kernels/json.ts`) writes its whole batch in one pass, with a writer chosen
once per column (`exec/kernels/json-parts.ts`): constant text and constant keys are encoded once,
and integers, short decimals, plain text and JSONB up to 64 KiB (`jsonb-canonical-sync.ts`) go
straight into the output buffer. The buffer needs more room than the exact result, so it is asked
for without waiting; when it is refused, or a writer declines a row, the resumable path measures
and writes instead. That path stays the definition of the text: `json-parts.test.ts` compares both.
Expanding JSON uses bounded native spill fragments, retires its producer, then waits cancellably
for complete re-admission through the shared idle pool. Completed rows are delivered once from
files using a separately funded row buffer. JSON and eligible hybrid-aggregate producers use
one ancestor registry, admission/restore controller and shared idle account through unary, EXCEPT,
UNION ALL, join and window parents. Consumed build siblings and completed UNION ALL arms are not
reopened. Window and UNION ALL initial and additional restore workspaces are fully admitted before
construction or reads. Bound document parameters are accepted and sized from their bound byte
extents; unbounded foreign document producers, front-end materialized JSON/JSONB without source
spelling, and JSON paths remain typed refusals.
Canonical traversal is iterative and charged. It writes an object's members in key order from a
sorted window of the next ones (`jsonb-key-window.ts`), as large as the grant has room for: an
object that fits is scanned twice, a wider one once more for each half window, and without room for
16 members once for each member.
`@>`, `<@`, `?`, `?|`, `?&`, `#>`, `#>>`, `jsonb || jsonb`, `jsonb - …`, `jsonb_set`, `json[b]_typeof`
and `json[b]_array_length` do not use that frame: they are synchronous batch kernels over the
canonical bytes (`exec/kernels/json-inspect.ts`, `json-edit.ts`). A result is a list of spans of the
arguments (`json-spans.ts`), charged at its exact size and copied once.

## Write-path measurements

Build core with `npx tsc -b packages/core`. Before rebuilding a candidate, copy the parent's
`packages/core/dist` under `~/.cache` (with a `package.json` declaring `"type": "module"` in its
parent directory). `scripts/write-insert-bench.mts --baseline <old-dist> --mode unique` measures
the constraint-check component in Node CPU time. `--mode single --durability relaxed|strict`
measures prepared one-row commits after a 100k-row table; `--mode load --load-mode tx|commits`
includes the durable million-row load and maintenance. Each reported Node pass runs in its own
worker process after one excluded warmup of the same build, keeping feedback and GC state separate.
Nine or more pairs alternate AB/BA; `--samples N` retains N timed passes per worker and
compares their mean. The paired CPU rule accepts a median gain above the deltas' IQR with
at least 7/9 wins; the reverse rule identifies regressions. Raw deltas, IQR, full range and
MAD are reported. `--require-gain` and `--require-no-regression` enforce these rules.
`--mode hash --hash-bytes 5|12` isolates the hot short-key checksum paths. `--worker candidate
--profile /path/to/load.cpuprofile` profiles only the second, timed pass (use `--samples 1`).
`--in-process` retains the shared-process diagnostic lane. `node scripts/write-load-bench.mts --mode tx|commits
--profile ~/.cache/load.cpuprofile` records a CPU profile around the load and maintenance only;
profile stop and serialization are outside the reported CPU/wall clock. Run with plain `node`, using the built
modules, and set `TMPDIR` under `~/.cache`.

`scripts/write-run-bench.mts --baseline <old-dist> --mode delta|bloom|encoder` isolates
sorted-delta run encoding, Bloom bit construction, or pending-entry/block encoding. It compares
exact output bytes before timing, then reports process CPU and wall for interleaved old/new
rounds. Input construction is outside the clock; `node --expose-gc ... --gc-before` also collects
setup garbage before each pass. Use `write-insert-bench.mts --mode load --load-mode tx|commits`
for the whole-load check.

Bloom partitions are stored run bytes (`write/runs.ts`, "Stored form"), including their bit
count, seven-probe count, bit array, directory and checksums. Changing the bit sizing, seeds or
probe formula changes that stored contract. Arithmetic-only Bloom optimizations must preserve
every encoded part byte for byte.

`scripts/write-browser-bench.mts --baseline <old-dist> --output ~/.cache/<run>` bundles those
built modules into real OPFS workers in a persistent Chromium profile on disk. The same mode
and durability options apply. The default is six interleaved old/new pairs after a discarded
warmup pair, with 20,000 relaxed singles or 2,000 strict singles. It reports renderer CPU
(including JIT/GC), dedicated-worker CPU, whole-browser CPU and wall time separately, with host load averages before and after each pass. `--profile`
adds two untimed passes. A fresh worker reopens each completed database and checks its row and
index counts. This is an owner-side component benchmark; it does not time SQL, the executor or
client transport, compare SQLite, or certify power-loss safety. Neither script publishes its
local numbers to the benchmark site.

Write-key hashes are computed together for the canonical seed-0 table hash and the second
stored Bloom seed, then retained in the charged key delta. Probes and flushes reuse them;
collisions still compare bytes. Disk-run merges compute their pair once per distinct emitted
key and reuse it across block/partition boundaries. No hash metadata or seed change is stored.
`write/key-hashes.test.ts` checks canonical results, byte-identical runs and reuse through growth,
rollback and release. Structural changes must pass the whole-load paired rule, not just a
component benchmark.

Contiguous flat non-null inserts share a bounded physical row range through validation, memory
admission, column copying and index-key preparation. Nullable, dictionary, constant and selected
inputs retain their selected-row semantics. Admission still splits at 2,048 rows; source buffers
are copied before the insertion borrow ends. `write/row-plan.test.ts` checks selection, validity,
ownership, index keys and reopen, including offsets across partial memtables and admission chunks.

## Bulk writes

What a statement that changes many rows pays once a step instead of once a row. The counts are held
by `testing/bulk-write-work.test.ts`, the results by `testing/bulk-write-pglite.test.ts` (generated
histories beside PGlite) and `write/key-sort.test.ts` / `write/key-delta-batch.test.ts`.

- **A DELETE of every row drops the storage** (`exec/modify-truncate.ts` `clearTable`): the
  catalog's TRUNCATE operation, with its isolation, rollback and replay. It reads no row and logs no
  key. The rows are visited instead when something is owed each one: RETURNING, a trigger, a foreign
  key that names the table, a full-text index, or a change feed (a live query was opened). They are
  also visited inside an explicit transaction, and below `CLEAR_TABLE_ROWS` (8,192). A whole row
  group of a larger table is still deleted row by row: the log has no record for a range of rows.
- **Other deletes read keys only.** A step reads the columns of the table's indexes
  (`readRowColumns`), writes each index's tombstones as one batch, and leaves one undo record
  (`write/deleted-rows.ts`: row ids, positions, and each index's keys packed in one buffer). The
  commit body, restamping, FTS notes and the change feed read that record.
- **Steps follow bytes.** UPDATE and DELETE collect up to 2,048 rows where the rows are narrow
  (`stepSpoolRows`), else 256. A step holds about `BATCH_TARGET_BYTES` of old rows (`#inSteps`); where
  a column has no fixed width a first step of 256 rows shows how wide they are. A read the memory cap
  refuses is done in halves, down to 256 rows (`#readStep`).
- **Index keys go in as a batch** (`KeyDelta.addBatch`). A slice of up to 2,048 entries is sorted as
  numbers (five key bytes after the slice's shared prefix, then the entry's place), ties compare
  whole keys, and the slice merges into the ordered leaves (`mergeSortedBatch`). A refused slice adds
  nothing. A flush reads the kept order (`#slotsInOrder`) and sorts nothing.
- **An index build sorts by prefix** (`write/key-sort.ts`): four key bytes and the slot in one
  double, sorted natively; only ties go another four bytes deeper. Its scratch is 8 bytes a key,
  charged with the order it builds (`bulkOrderBytes`), or 16 past 16,384 keys, which are sorted in
  parts and merged so the sort can yield.
- **An index build is an external sort** (`write/index-build.ts`), so its memory does not grow with
  the index. Its entries fill one key delta of its own (`IndexFill`), at most an eighth of the cap
  and 32 MiB (`indexBuildBytes`). An index that fits joins the live memtable. A larger one is
  written as sorted runs, a run each time the delta is full, merged at the merge policy's fan-in;
  a unique index then reads the runs once in key order for a key two rows hold, unless their key
  ranges show there is none. The runs are in no root until the table's next flush, which takes over
  their writers and writes none of them again. Until then a rowless frozen memtable
  (`Memtable.built`) holds the build's place, so ordinary flush order, rollback and snapshots apply.
  The log has only the catalog change: an open that finds it builds the index again, within the same
  bound, and finds the runs of the build before it free.
- **`checkIntegrity` compares an index with its rows by a sort-merge** (`write/index-check.ts`). The
  rows are read once in storage order, their keys encoded again and put through an index build's
  external sort (fan-in 32, in extents no root names); one merge against the index's cursor counts
  missing and orphan entries exactly. Nothing is written for an index that fits its piece, or while
  the rows come in key order. A sort refused memory or space falls back to comparing each batch of
  index entries with its rows, which finds the same and rereads pages. The one request of a
  comparison that queues in the governor is its first: one group for the cursor, the row reads and
  the sort (0 bytes), which names what the check holds: 16 KiB that are not spillable, because the
  governor would count on a spillable grant to come back while the check waits. The sort then begins
  only with memory free at once or idle in the write path (`Grant.takesIdle`: a check ends by
  itself), and grows without queueing: a queued request stops every other grant from growing, and
  may wait for what the check holds. Under way it tries again for about 0.1 s; refused then, no later
  index of that check is sorted. It writes only while the store has room for the piece and 64 MiB for
  other writes (`StoreSession.estimateRoom`: the browser's estimate; unknown counts as room, and so
  does one that fails or takes more than a second, which is not asked again in that check).
  One check runs at a time, so two never wait for memory the other holds. Only an error that proves
  damage is a finding (`isDamage` in `write/engine.ts`); any other, memory refused to the check
  itself (53200) included, fails the check. `close()` ends the running check and the queued ones.
- **An index range is read by page** (`exec/index-access.ts` `#readSelection`), for every statement:
  each batch of locators is sorted and read by one `TableScan` of the picked positions, so a page
  decodes once a batch. The room beside the cursor's own step is never waited for; where a page needs
  more, the rest is read one row at a time.
- **A page in an index's order is read from its end** (`lower/ordered-page.ts` marks the source of a
  top-N sort, or of an ungrouped `min`/`max`; `exec/ordered-page.ts` reads it). The walk finds the page's
  last row and every row that ties with it on the index's columns, and the source reads those only, in
  storage order. The plan above does not change, so ties keep the scan's order. The walk counts its cost
  in rows of a scan and gives up when the scan is cheaper. It takes memory only if some is free. Not
  covered: rows an index lacks (a NULL in one of its columns) that sort first, conditions on JSON or
  full text, `WITH TIES`, volatile statements, and row locks.
- **The newest rows of each key are read from its ends** (`lower/key-ends.ts` marks the lookup,
  `KeyEnds` in `ir/ir.ts`; `write/range-cursor.ts` reads them). `ORDER BY at DESC LIMIT 1` per chat,
  `row_number() … <= n`, `DISTINCT ON` and an ungrouped or grouped `min`/`max` read a few entries of
  each chat with an index on `(chat, at)`, with those that tie, however many the chat has.
  `testing/key-ends-pglite.test.ts` compares with PostgreSQL and with reading whole keys.
- **A long list of constants costs one lookup per value** (`IN (…)`, also written as ORs of one
  column). A list compiles once per scan into sorted intervals (`page/predicate.ts`); pages find a
  value by binary search, or in a hash set of the bytes (`hash/byte-set.ts`), and so does the kernel
  for rows in memory (`InLookup`, `exec/kernels/logic.ts`).
- **An index read leaves out the columns only its own condition used** (`lower/narrow-reads.ts`). When
  none is left, as in `count(*) WHERE chat = 7`, the entries are counted and no row is read: by the
  point count (`exec/fast-point.ts`), which holds one cursor for as long as it takes, or as rows of no
  columns (`IndexFetch.pushRows`). An index cursor gives visible rows only, so the entries are the rows.
- **MERGE writes a batch's rows by clause** (`MergeWriter.#writeTogether`) when the target has no
  trigger, full-text index, generated column or closed text set (`allowedValues`) and no clause calls a sequence. Every
  value is computed and checked before the first write; if one is refused, the batch is done again
  one row at a time, so the first bad row in row order is the one reported. Two refusals of one batch
  that only a write can find (a key too long, a target matched twice) come in clause order.
- **Staging asks the undo log only when it matters** (`#frozenPastBound`), and keeps the answer until
  a rollback or a staging rewrites the log (`undoRewrites`).
- **A scan skips a group whose every row is deleted**, so the first read after a bulk write does not
  walk its marks.

Measured in Node 24 on an M-series laptop with memory storage, each engine in its own process, in ms;
"first" is the first run in a new process and pays compilation, "best" is the least of 3 to 10 runs.
`p` has 2,000 rows, `o` 100,000 (indexes on `cid` and `at`), `l` 300,000 (index on `oid`).

| Statement                                                       | Before, first / best | Now, first / best | PGlite, first / best |
| --------------------------------------------------------------- | -------------------- | ----------------- | -------------------- |
| UPDATE of 2,020 scattered rows by index range                   | 88 / 30              | 52 / 13           | 19 / 5.3             |
| The same rows updated again and again                           | 95 / 47              | 84 / 25           | 19 / 15              |
| `DELETE FROM l`                                                 | 668 / 635            | 4.0 / 1.6         | 96 / 94              |
| `DELETE FROM l WHERE id % 2 = 0`                                | 363 / 289            | 168 / 128         | 61 / 57              |
| `CREATE INDEX` over 36-byte random text, 100,000 rows           | 96 / 73              | 104 / 53          | 50 / 45              |
| `MERGE` of 1,001 rows (501 updates, 500 inserts)                | 91 / 19              | 62 / 6.5          | 4.0 / 2.8            |
| `UPDATE o SET total = total + 1`                                | 939 / 828            | 545 / 410         | 849 / 847            |
| `INSERT` of 2,000 rows with md5, a NUMERIC division, a document | 85 / 70              | 80 / 67           | 8.7 / 8.2            |

The INSERT's time is the document: the same statement without it takes 3 to 6 ms, as PGlite's does.
The page read after an UPDATE (`ORDER BY at DESC, id LIMIT 25`, a scan) costs what it did before: 5 ms
once warm, 20 to 40 ms for the first one, which is planned again and shares the thread with the flush.

## Row triggers in batches

A FOR EACH ROW trigger used to cost a nested command for every row and body: its own command
context, plan binding, memory admission, savepoint and task turns, 2 to 5 ms in all. The definitions
often prove that nothing can tell many rows' firings from one after the other. Then the statement
runs on the ordinary write path, and its bodies run for up to 2,048 rows at a time.

- **What may** (`owner/trigger-batch-plan.ts`, whose header has the whole list): `INSERT ... VALUES`
  bodies, and `UPDATE`/`DELETE` bodies that find their rows by equality on every column of an index,
  beside any other condition. Each target is written by bodies of one table, event and timing only,
  and by nothing else in the statement. The plan is kept with the statement's plan, per catalog.
- **What may not**, each because a later row could see it: a target with triggers of its own, BEFORE
  and AFTER bodies writing one target, a body that moves a key, a deleted row others reference,
  subqueries, generated columns. Those run row by row ("Ordinary native SQL row triggers").
- **Values made as they run.** `random()` and `gen_random_uuid()` have no order to keep, so each cell
  is computed once, for the batch. A sequence's numbers have one: a batch is allowed only where one
  writer uses the sequence, which is the statement or the bodies of one event that insert into one
  table (`checkSequences`); several rows per event then draw event by event. A value that is read twice, or that decides which row
  is found, runs row by row. The run after a failed batch computes everything again: nothing of the
  batch was shown, so a sequence only has a gap.
- **RETURNING, ON CONFLICT and MERGE** keep the ordinary writer: its rows are what RETURNING shows.
  Where no batch may run, `owner/row-trigger-hooks.ts` fires the triggers around each row it writes
  (`RowTriggerHooks`, exec/row-hooks.ts). That is refused (0A000) for triggers of triggers, actions
  that fire triggers, and a BEFORE body whose rows reference the row not yet there.
- **A sequence shared with a BEFORE body.** The row path reads all input rows before the first BEFORE
  body, so with two rows its numbers would come in another order than PostgreSQL's: refused
  (`owner/sequence-order.ts`), and exact for one row.
- **How** (`owner/trigger-batches.ts`): the table writer copies the OLD and NEW columns the bodies
  read (`TableRowTriggers`, access/modify.ts). INSERT bodies become one insert, in the order of
  events, then of bodies. UPDATE and DELETE bodies look up every target at once and apply the events
  of one target one after the other, each on what the one before it left, with NOT NULL and CHECK
  asked at every step. A target is written once, in the place its last event gives it.
- **Errors.** A batch reports none. Whatever goes wrong, short of a cancellation, the statement is
  rolled back and run again row by row in the same transaction, and that run decides the result or
  the error. So a statement that fails costs both.
- **Memory.** Batches start where 8 MiB (an eighth of a smaller cap) is free at once, or where only
  the writer itself holds the rest, or a flush or a merge that will return it. Where neither is so,
  the writer gives back what it keeps idle, and they start with what is free then. The statement
  keeps 2 MiB (a 32nd of a smaller cap) and grows only without waiting; where that is not free
  either, no batch is tried. A statement the cap refused after it changed more than 8,192 rows
  stays refused: row by row it would take about a millisecond a row to meet the same limit. One
  that started with less than the 8 MiB runs row by row then: it may fit there.

`testing/trigger-batches-pglite.test.ts` compares generated triggers and statements with PostgreSQL
and with the row by row path; `testing/trigger-batches-work.test.ts` bounds plans, admissions and
writes, and covers cancellation and refused memory.

CPU of one statement over 2,000 rows, per row in ms, best of 6 (Node 24, M-series laptop, memory
storage, each engine in its own process):

| Trigger                                            | Before | Now   | PGlite |
| -------------------------------------------------- | ------ | ----- | ------ |
| `INSERT INTO audit` after INSERT                   | 2.75   | 0.007 | 0.006  |
| the same after UPDATE                              | 2.51   | 0.005 | 0.007  |
| the same after DELETE                              | 1.94   | 0.002 | 0.004  |
| a counter row by key, after INSERT                 | 3.45   | 0.008 | 0.011  |
| the same, every row to one counter                 | 4.77   | 0.011 | 0.026  |
| `INSERT INTO audit` before INSERT                  | 1.71   | 0.002 | 0.005  |
| a condition on NEW that one row in a hundred meets | 2.32   | 0.003 | 0.012  |
| three statements a row                             | 4.58   | 0.005 | 0.013  |
| an audit row per row ON DELETE CASCADE deletes     | 2.48   | 0.010 | 0.010  |

"Before" is over 400 rows.

## Foreign-key actions in batches

A statement that reached ON DELETE SET DEFAULT, or any action ON UPDATE names, ran every row of it as
a nested command, as a trigger's body did. It now runs on the ordinary write path, where the
statement's end runs the actions for all its parent rows together (`write/transaction.ts` `#actions`).

- **What may** (`owner/trigger-batch-plan.ts` `explicitActions`): every table the statement and its
  actions write is written through one foreign key only, and none of them is also asked for references
  by RESTRICT or NO ACTION. A default is a constant. Row triggers on these tables run in batches
  beside it, under their own rules. A table that references itself stays row by row.
- **How.** The children of every changed key are found first, then written together. SET NULL and SET
  DEFAULT write one value; CASCADE each parent's new key. NO ACTION asks whether another row took the
  key, RESTRICT does not.
- **What depends on the keys** is found on the way, and sends the statement back to the row by row
  run: a CASCADE where a later row leaves the key an earlier one took (its children move twice), a
  default that is itself a key that leaves, and every row that breaks a rule. As with triggers, that
  run alone decides the error.
- **CASCADE and SET NULL on delete** were on this path already, with one write per parent key. The
  children of many keys are now one write of up to 2,048 rows, unless two foreign keys reach one
  table or a table references itself. A write asks its rows' rules in row order, so the first
  parent's child still names the error.

`testing/referential-batches-pglite.test.ts` compares generated modes, keys, defaults and statements
with PostgreSQL and with the row by row run; `testing/referential-batches-work.test.ts` bounds writes
and admissions, and covers cancellation and the definitions that stay row by row.

Measured as above, 2,000 parents with one child each, per parent in ms:

| Action                | Before | Now   | PGlite |
| --------------------- | ------ | ----- | ------ |
| ON DELETE CASCADE     | 0.031  | 0.009 | 0.009  |
| ON DELETE SET NULL    | 0.039  | 0.006 | 0.012  |
| ON DELETE SET DEFAULT | 1.38   | 0.009 | 0.024  |
| ON UPDATE CASCADE     | 1.43   | 0.012 | 0.017  |
| ON UPDATE SET NULL    | 1.13   | 0.011 | 0.013  |

## Write-memory pressure

Column appends copy into the chunk's charged arrays and clear their borrowed source slot on
success or failure. A live chunk or retained view must not keep an earlier input batch alive.
The generated `scripts/write-column-lifetime.test.ts` campaign checks input-buffer collection
in an isolated Node process while copied chunks and their views stay live, across every layout,
flat/constant/dictionary forms, selections, nulls and successful/full/denied append exits.
It checks copied bytes after the producer recycles its buffers; forced GC is a lifetime witness,
not a certification of peak RSS or native storage memory.

The write grant keeps an admitted working minimum and charges live memtables and scratch.
Released variable-length byte arenas are reused by exact capacity, within a fixed writer pool
(at most 8 MiB or 1/32 of the governor cap, plus 132 KiB of bounded bookkeeping). Active column
objects, source slots and numeric arrays keep their ordinary lifetime. Cached arenas remain
allocated to the write grant; pressure discards them before spilling live rows, and reclaim
returns their credit. A chunk borrow delays reuse until its last reader releases it. Mixed
resident/disk row assembly keeps its resident sources borrowed until copying finishes or fails.
Its unused growth after a wide-batch estimate is reclaimable: a waiting merge can take that
capacity without waiting for another writer call. Metadata has its own grant and uses the
same retrying budget for root/statistics charges, group-directory chunks and run readers.
If its allocation cannot grow, that budget returns idle write holdings and retries. If live
reader memory still prevents growth, publication unwinds its provisional writer and lock,
then waits on task turns until headroom returns, checking close and abort while waiting.
Temporary pressure never becomes a fatal writer failure. Only an individual allocation
larger than the entire cap gets the typed `MetadataAllocationTooLargeError` size refusal.
Reclaim preserves both allocated bytes and outstanding loans; it never frees a reader's live buffers.
`write/metadata-pressure.test.ts` generates reader-held memory through flush, staging, merges
and durable reopen on memory and simulated IndexedDB.
The admitted metadata step includes the keeper's complete decoded/output list-page
window (`256 * LIST_PAGE_EXTENTS`, 1 MiB at the native page size), alongside the run
encoder, root and directory buffers it overlaps. Reclaim returns only credit above that
minimum. Maintenance therefore does not depend on a preceding flush's unused high-water
credit after a competing execution takes the free capacity.
At the next admission boundary, an attempt may have published successfully or aborted.
Both are settled under `ExtentWriter`'s lifecycle contract. Pressure tests require no
unpublished writer bytes or releases still in flight; they reject open, publishing and
indeterminate attempts. Publication does not excuse fresh admission while retaining
provisional ownership. The original six-insert pressure histories still reach actual growth
with real competing buffers, exact durable rows, and a zero final charge.
`write/low-cap-minimum.test.ts` generates both warm and native-reclaimed metadata routes,
keeps all 40 original generated scenarios per seed, and checks exact current/reopened rows over memory
and IndexedDB. Its explicit examples include the coverage regression and its reduction.

The initial row minimum also funds the WAL recovery scanner. After recovery and run
validation have drained, the owner retires that scan-only forecast before announcing
readiness. The four-MiB row working minimum, real allocations, outstanding loans and any
prepared row step stay protected. Completed recovery must not retain unused credit ahead
of a query's independently admitted minimum. `write/recovery-credit.test.ts` and
`testing/native-recovery-credit.test.ts` generate in-flight reads with real competing
buffers, prepared rows, exact reopen/continued writes and zero final charge.

Replay stores the log tail in memtables it cannot flush before recovery ends, so it admits each
step first (`#replayStep`): an insert step of at most 2,048 rows with the insert path's own step
charge (`write/step-charge.ts`) plus what replay allocates beside it (its key batch, ordered-entry
leaves, a copied column list; sized as a new memtable past a row-id gap), a chunk of at most
2,048 deletes with its tombstones' delta growth, an index rebuild's key delta (and its memtable
when one opens), reads and entries chunk by chunk, and each staged group of a committed large
transaction (its memtable and key deltas). A read (a group's deletions, a staged commit's
directory, a group root, a chunk of an index rebuild's rows, never more than one group) is a step
whose attempt reads through a budget capped at its admission (`write/replay-read-budget.ts`): it
allocates no more than it was admitted, and parses its chunk directories on that budget rather
than the owner's cache, so a refused attempt needed more than it had and its retry needs the same.
It is retried with its first refused request admitted on top (at least twice as much), starting
from what the last read of its kind held. Each is admitted from the row account's headroom or the owner's idle forecasts, else by
waiting as the writer's own growth, cancellable through the open's signal
(`OpenWritePathInput.openSignal`, which `openOwner` passes); the admitted bytes stay held
from reclaim until the step ends, as a waiting write's do, so a queued admission's reclaim cannot
take them back while the step is granted. The state pin a step may publish and replayed FTS
mutation tracking are metadata admitted the same way; the pin stays prepaid from one step to the
next (a step that must wait gives it back first) and the open retires it when replay ends. A step that could never fit refuses the
open with `ReplayMemoryError` (53200) naming the refused requirement and the capacity it was
measured against, leaving the log as it was; a read that cannot be admitted more than its last
refused attempt had names that attempt plus one byte. A budget refusal that still escaped replay
would reach the open typed the same way (`ReplayMemoryError.fromEscaped`, counted in
`ReplayMemoryError.fallbacks`, which the generator holds at 0). Replay steps are charged what they store, not a
multiple of it (`StepTable.replay`): one row's fresh arena is its one resize, a memtable that does
not take the step's rows (`memtableTakes`, the rule `liveMemtable` decides by) grows nothing, the live chunk's text arenas grow one column after another (`arenaGrowth`: each peaks beside the columns before it at their final sizes, as `Memtable.append` fills them), index
keys are their encoded bytes (a marker and each column's encoded width, a varlen value with its
escaped 0x00 bytes), a key delta grows by the step's distinct non-NULL keys it does not already hold (`deltaKeys`, in a logged insert's steps and an index build's chunks, `#backfillEntries`: looked up in the live delta only when they would resize it, and only until no find can change the charge, each key encoded in one lookup replay holds admitted from its first insert into a table with indexes or its first index build until it ends, across tables, as wide as the longest key the widest table's indexes accept plus 16 KiB recording the slots it finds, about 55 KiB for a text secondary index and 64 KiB for a text primary key, `#holdLookup`, `KeyLookup`, so pricing never depends on credit the account could give back; a key it holds adds an entry, and the step's put adds the rows it found at their slots without encoding them again, `putKeys`; a key's bytes are its encoded length, a NUMERIC value's included, `decimalKeyBytes`); a tuple with a NULL is never encoded, so a wide value beside a NULL never reaches the key batch (`putKeys`); an inserted step's keys go in once its rows are in, one index after another (`#putEntries`: each delta peaks beside the deltas filled before it at their final growth, and beside every chunk at its final size); and a
key batch and a fresh arena by their exact growth. A step whose quick upper bound fits the account at once is admitted that bound (`StepTable.bound`: every entry a new key, a varlen key at twice its bytes, `#replayStepBounded`); the exact charge is sized only when the step must wait or be refused, so a refusal names the same amount. A hold that fits the credit the account already holds takes no step (`#replayHold`). Live inserts keep the wider bounds (their text arenas each at its own peak, summed): their
slack covers admitted rows reclaimed before a step stores them and the rollback pin no step
charges, which exact charges expose there. A live step is also charged the live writer's key batch
as its keys grow it from 4 KiB, at the widest of its indexes' and enforced foreign keys' key bounds,
with its offsets (`liveKeyBatchBytes`). Past the batch target its keys are encoded a target at a
time, so it is charged a full batch, or for one key past the target (a foreign key's child key or a
tuple with a NULL, which no index limit counts), twice that key's encoded length (its varlen bytes
with each 0x00 escaped, and 32 B a column): each later column regrows it beside the buffer it
replaces. The writer goes back to 4 KiB once a step's keys are used (`#encode`), and after a re-key
(`captureRekey`). While recovering, the commit account keeps only the log appender's header beside
what it has allocated (the appender is built when recovery ends).
`testing/replay-admission.test-support.ts` (run in sixteen files, `replay-admission-generated-1..16.test.ts`: each seed's drawn histories in four quarters, then its corners in two halves, each seed's reach asserted over its six in `replay-admission-seed-1|2.reach.test.ts`; then the pinned examples; under `MINNOW_SEED` a committed seed replays in the files that ran it, any other seed in seed slot 1's, and the other slot's files skip) generates tails (multi-row, one large value, one
value of 12-15 MiB, a small row after a full memtable, one commit past 2,048 rows, deletes only,
index rebuilds over narrow, wide, duplicate and composite keys (text keys with 0x00 bytes among them) and over small groups of
incompressible rows, a staged commit and a staged rollback's gap, ALTER, deletes of rows that
share keys, and index rebuilds past the recovery row floor over stored deletion bitmaps) × caps ×
competition (a temporary holder, a queued admission, a holder that leaves on a timer whatever the
open waits for then) × outcomes (complete, cancel, crash while waiting) through `openOwner`. Its allocation oracle (`testing/replay-allocations.ts`)
attributes every byte the write owner's four accounts allocate while the open replays: a step's
row-account growth stays within its charge (steps charged 0 and read attempts included) and its
metadata within its prepaid pin, and anything allocated outside a step must be admitted otherwise
(the table below), or the case fails. Its heap side (`testing/replay-heap.ts`) samples live
memory after full collections (repeated until two readings agree, with V8's retention of dead maps off, Maglev off and background compile jobs installed first; `testing/replay-heap.test.ts` checks that the first and last still work, and notices Maglev left on only now and then) at replay steps (every 64th step, the stride doubling after each 16 samples so the last sample is within a stride of the end, which the generator asserts, and every step of 2 MiB or more) and compares its growth with what the governor's
holders have allocated, less the simulated store's own buffers: what replay holds that no account
charges may not pass 8 MiB (JS objects: segments, parsed roots, a memtable's own fields, the array headers of an ordinary memtable's key deltas; a staged group's deltas charge theirs, `KEY_DELTA_OBJECT_BYTES`). An index build over many small groups may not pass 1 MiB: what it keeps does not grow with the group count. `MINNOW_HEAP_SUMMARY=<file>` appends each case's uncharged peak to a file. It then checks that each opens when it fits: every
refusal's requirement is at most the open's exact peak (what its accounts allocate, plus the
owner's mandatory holdings) plus the stated slack of one step and one prepaid state pin; a cap
below it refuses unpressured and beside a holder; and the smallest cap that holds that much and
the owner's minimum opens, unpressured, beside a queued admission and beside the case's own
competition. A tail cut by a power loss inside a multipart transaction opens wherever the store
before that transaction opens, at the case's cap and at that store's smallest cap. The admitted
owner itself, its competition gone, reads every committed row before it closes (each table's row
count, and every column of the tables that have more), and a generous reopen reads them again.
Each seed's reach counts its drawn histories alone: 64 of every shape, then one of each corner
the declared states need (`CORNERS`: every shape, and the dimension values a state depends on,
the rest drawn); the pinned examples run as tests of their own and count none.
`testing/recovery-main-fit.test.ts` pins the review's two main-readable images (a torn 36 MiB
transaction at 24 MiB, a row of 1,024 safe BIGINTs at 40 MiB). `write/recovery-replay-admission.test.ts` and `write/recovery-commit-floor.test.ts`
pin the wait, the refusal and a cancelled open.

What replay allocates, and what admits it (the oracle's attribution; sites from
`MINNOW_REPLAY_SITES=1`, which prints every allocation's site):

| What replay allocates                                                                                                                                                                                                           | Account  | Admitted by                                                                                                                                                                                                                                                                                                                                                                                             |
| ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| A logged commit's body: each frame's copy, their concatenation, `decodeBody`'s copies of its blobs (a logged column's copy is dropped once decoded; a varlen column's, which its decoded values view, once its rows are stored) | rows     | a replay hold each (`#replayHold`), freed when the commit is replayed                                                                                                                                                                                                                                                                                                                                   |
| A logged insert's decoded columns (`decodeColumn`): offsets, validity and fixed-width values; a varlen column's values view its blob                                                                                            | rows     | a replay hold (`#replayRows`), freed once its rows are stored                                                                                                                                                                                                                                                                                                                                           |
| A logged insert's rows (`ColumnChunk`, memtable arenas), its index keys (`KeyDelta`, ordered-entry leaves in slabs of 16, `ORDERED_SLAB_BYTES`) and the key batch that encodes them (`KeyWriter`, `KeyBatch`)                   | rows     | its insert step (`#replayInsertStep`, `write/step-charge.ts`)                                                                                                                                                                                                                                                                                                                                           |
| A logged delete's tombstones and their keys                                                                                                                                                                                     | rows     | its delete step                                                                                                                                                                                                                                                                                                                                                                                         |
| A memtable a step opens, with its empty key deltas                                                                                                                                                                              | rows     | the step that opens it: an insert step, a staged group's (`stagedGroupBytes`, with its deletion marks), an index build's key delta step (`#indexDeltaBytes`)                                                                                                                                                                                                                                            |
| An index build's entries (`#putEntries`: key deltas, leaves, key batch)                                                                                                                                                         | rows     | a step per part of a chunk of rows (`#backfillEntries`, at most `FILL_STEP_BYTES` of keys); past the build's bound the delta is written as a run and freed (`#spillReplayed`), its encoder, writer and merges charged to the metadata account                                                                                                                                                           |
| An index build's row reads, its key columns only: pages (`PageCache.read` through `ChunkReader`), chunk directories, out-of-line values, gathered vectors                                                                       | rows     | a read attempt per chunk, within one group (`#replayRead("rows")`, capped by `ReplayReadBudget`); the assembled chunk at its full buffer sizes, charged before it is built, until stored; its workspace (each row's and each chunk's share, a view per indexed column only) charged before it is built; a page cache entry charges `ENTRY_OVERHEAD` (768) beside its data while it lives, pinned or not |
| An index build's segment list: a wrapper a segment (`SEGMENT_WRAPPER_BYTES`); a stored group's root and entry are dropped once its rows are read (`dropRoot`)                                                                   | rows     | a replay hold for the build's life                                                                                                                                                                                                                                                                                                                                                                      |
| An index build's row ids                                                                                                                                                                                                        | none     | not charged: one chunk's (at most `MEMORY_CHUNK_ROWS`), collected per segment                                                                                                                                                                                                                                                                                                                           |
| A group's root (`MetadataReader.groupRoot`) and its deletion bitmap (`#bitmap`)                                                                                                                                                 | rows     | a read attempt (`"root"`, `"deletions"`)                                                                                                                                                                                                                                                                                                                                                                |
| A committed staged transaction's group index and pages                                                                                                                                                                          | rows     | a read attempt (`"directory"`)                                                                                                                                                                                                                                                                                                                                                                          |
| A state pin a step publishes (`RootPins.pin`, `#pinState`)                                                                                                                                                                      | metadata | the step's prepaid pin (`REPLAY_PIN_BYTES`)                                                                                                                                                                                                                                                                                                                                                             |
| The log scan's frame buffer (`scanLogIncremental`)                                                                                                                                                                              | rows     | the owner's boot minimum (`RECOVERY_SCAN_BYTES` of the row minimum)                                                                                                                                                                                                                                                                                                                                     |
| Replay's column mappings and their step descriptors (`#replayStepTables`), FTS journal and mutation tracking, table statistics, a built index's record (`#rememberIndex`), run readers, group directory builders                | metadata | a metadata retry (`#metadataRetry`: `MetadataBudget.retry` waits for what it was refused)                                                                                                                                                                                                                                                                                                               |
| The write path as it opens, before replay (`#open`, `#load`: the manifest root, catalog, group directories, commit buffers, key batch)                                                                                          | all four | the owner's boot minimum (each account's `WriteCredits.minimum`)                                                                                                                                                                                                                                                                                                                                        |
| The commit buffers recovery keeps (`CommitBuffers.create`)                                                                                                                                                                      | commits  | the commit minimum                                                                                                                                                                                                                                                                                                                                                                                      |

Extent-list preparation and `GroupWriter` page buffers use that metadata budget too:
reclaimed idle row credit is never mistaken for prepaid publication workspace. Only the
keeper's internal metadata-pressure request can reach the outer retry; genuine external
extent-sink errors remain fatal. Optional resident release lists and page dictionaries use
nonwaiting admission and fall back to the smaller disk/plain route instead of demanding
more credit. After durable installation, the keeper borrows its exact committed list from
the already funded root, as on reopen; it releases the separate keeper reservation without
releasing the root's ownership. Standalone keepers retain their own list charge.
Before constructing a column group, the writer prepays its simultaneous column buffers,
validity, sketches, directory entries, inline pages, encoder/resize overlap and one tail
serialization. Native immutable chunks cache their actual row/value bounds; large values
contribute pointer bytes to the page, with a separate bounded part/prefix allowance. Small
TEXT inputs no longer allocate a full raw target for every column. Optional dictionaries
leave the mandatory remainder prepaid. Their growth takes prepaid surplus, then free governor
credit without waiting or reclaiming, so the same rows get the same encoding whenever credit is
free (within the dictionary bounds and cost rule); only a refusal of both turns the rest of the
chunk plain. A columnar sort interns such a plain stretch into its
dictionary, and a grouping or percentile probe offers its rows beside the chunk's codebook
(`testing/writer-dictionary-flip.test.ts`). Directory/sketch bytes
are charged before serialization and dropped after append; packed tails retain descriptors.
A complete group or step forecast above the cap raises SQLSTATE `53200` before allocation or
queueing. Generated `write/group-minimum.test.ts` and `write/group-value-bounds.test.ts`
check wide fitting/oversize schemas, mixed physical types, NULLs, inline/large boundaries,
rollback cache invalidation, exact page-oracle output and zero final charge. The committed
`next-writer-insert-bench.mts` compares narrow, wide numeric and wide TEXT native flushes;
setup, decoded input creation, verification and close are outside its CPU clock.

`testing/native-write-pressure.test.ts` covers six direct native 1 MiB TEXT
inserts at 32 MiB, generated microtask interleavings, competing reader buffers, provisional
writer unwind before admission, exact rows, one root charge before/after reopen and zero
final charge. `testing/native-root-list-funding.test.ts` pins the identity and pending-state
handoff guards and the standalone keeper lifetime. Its optional-workspace
companion pins both cheaper fallbacks under fully occupied ordinary credit.
The dictionary fixture supplies its immutable row/value bounds and prepays the full plain
step before its competing reader takes the rest; observers forward the mandatory remainder
to optional admission. Publication-pressure histories give their reader every idle account
forecast and observe grouped waits too, so native account netting cannot bypass the pressure.
Growth first moves idle row, metadata, WAL and merge credit into the next step. Before a
global wait it returns unused forecasts and admits the complete remaining requirement in
one group. Live buffers, loans, prepared rows and funded active steps remain owned. Cold
run readers open before private merge credit or a provisional writer is retained. The
merge's ByteBudget prepays its I/O, so its complete admission can use the whole cap without
a legacy reserve loan. The funded metadata window survives the merge-account handoff.
An idle writer returns forecasts when a fitting reader needs them. A read-only SELECT in
an existing writable transaction retains its read view without pinning future write credit;
row, DDL and native-command writes are forbidden on that internal read-only statement.
`write/credit-growth.test.ts` keeps all competing accounts backed by real buffers while
checking completion, cancellation, one complete deficit and zero final charge. The idle
credit and write/query suites cover prepared handoffs, phase notifications, forecast reuse
and exact SQL reads at 52, 56, 60 and 64 MiB. A zero-progress reclaim callback returns
without notifying its own governor drain; genuine phase settlement wakes queued requests.
Native maintenance, cold-merge and WAL-continuation
suites keep active work funded while unrelated phases wait or grow.
Oversized insert calls admit at most 2,048 rows at once, so an entire call's conservative
estimate does not need to fit beside other working grants. Eligible pending chunks stage
between pieces of the same call; uniqueness, foreign keys and rollback still span the whole
statement. `write/batch-admission.test.ts` generates these calls with another real working
buffer occupying ordinary capacity, over memory and the IndexedDB fake, through durable reopen.

`testing/modify-progress.test.ts` keeps two generated 20,000-row UPDATE/DELETE histories
per seed at 64 MiB. Each original RNG position has its own 120-second test budget;
the UPDATE still has its 30-second assertion. The campaign checks both histories,
their unchanged generated inputs, and the union of producer-retirement, merge-credit,
row-result and cleanup reach. This partitions the test budget, not the native workload.

`write/low-cap.test.ts` generates loads under 32/48/64 MiB caps over memory and the IndexedDB
adapter on its fake. It exercises idle estimates, allocated working buffers, active loans,
merges, metadata growth, exact rows and durable reopen, with declared reach. Its stored rows
are small to bound the in-memory virtual disk; the separate native W5M reproduction covers
the canonical 200-column workload at 256 MiB. No stored format changes are involved.

A non-unique key can occupy a whole memtable. Delta traversal visits ordered chains linearly,
uses an in-place O(n log n) sort for arbitrary row-id/tombstone order, and checks the shared
worker task clock while gathering, sorting and emitting entries. Scratch belongs to each
traversal, so suspended traversals can overlap safely. `write/hot-key.test.ts` generates full
chains and checks order and cumulative task progress. The Node-only generated CPU-ratio
check lives in `scripts/write-hot-key-cpu.test.ts`, outside the browser core.
`scripts/write-run-bench.mts --hot-key` measures the built component in interleaved CPU rounds.
Stored run bytes and the Bloom format are unchanged.

Delta array constructors and growth copies pay before allocation, retaining the old capacity's
charge until the copy finishes. Cached key-range copies pay for replacement overlap too;
when funding is unavailable, their cache is shed and uniqueness uses full probes. A nonempty
layer with no funded bounds is never skipped. `write/range-pressure.test.ts` generates these
histories through a held flush and durable reopen over memory and simulated IndexedDB.
Each traversal charges its order and chain buffers and refunds them on success, cancellation
or failure. Published-run encoding uses the metadata budget for that temporary workspace, so
pressure unwinds the publication and waits through its retry path. A publication's point of no
return is its durable root switch: the pins it makes after it (the state pin, a flush's re-point
pin) are funded before it (`#fundPins`), since nothing after the switch may be refused
(`testing/publication-funding.test.ts`). A flush reads an older group's deletion bitmap through the
metadata budget, so pressure there is retried too; a scan reads a bitmap through its own budget,
whose read bound includes the bitmap's bytes. Dropping a delta while a
traversal is suspended keeps its source arrays charged until the last traversal settles.
`write/key-hash-accounting.test.ts` intercepts native constructors independently of the
charge callbacks and checks capacities, overlap, refusal, constructor failures and release.

### Versioned catalog grammar

`durable-format.ts` assigns MCAT1 logical records, MCRT1 native indexes, MCPG1 data pages and
MCHG1 WAL changes. Each field is an ID varuint, flags byte (bit 0 required), length varuint
and payload. Field IDs span u53; every reserved flag bit refuses. Required fields use registered numeric IDs; unknown required fields,
features and versions refuse. Reserved future semantic fields also refuse when marked optional.
FTS definitions use family21/config26; physical state never becomes opaque catalog data. Every known catalog field is semantic and requires understanding when present. Unknown optional
fields are tolerated only by explicit read-only inspection, without retaining opaque payloads.
Inspection results cannot initialize a writable Catalog, plan mutations, replay changes, or feed
an encoder, including nested inspection records inside freshly constructed operands.
External input checks expand each distinct object once, with temporary identity sets proportional
to the input graph. Cycles refuse. Internally planned/replayed results use shallow construction
checks rather than re-walking the entire resident catalog; public replay still checks its operands.
Writable native/portable decode defaults to full understanding; requiredFeatures is sorted/unique
and coherent with nonempty sections. Separate pre-fence root reader/writer gates enforce read
and rewrite capabilities; an older writer refuses any database it cannot fully rewrite.
Records retain exact typed vectors, decimal coefficients, bigint sequence settings and UTF8
identifier boundaries. An individual record is capped at 4 MiB. Catalogs stream one admitted
record at a time across 256 KiB pages and 64-way indexes, including records crossing pages.
Read/abort/cancel paths return codec IO and temporary graph-validation charges. This does not
claim new accounting for the existing CatalogView definition residency model.

Native byte columns have an explicit BYTEA catalog descriptor; SQL BYTEA remains refused by the
front end. Safe integer payloads must be exact within ±(2^53−1), without negative zero, for
int64-family values, decimal coefficients and interval microseconds. Per-slot payloads under SQL
NULL stay uninterpreted; active scales/specials
retain their bounds. Catalog admission checks per-kind fields, declared/physical type agreement, exact missing-value
shapes and FK support-key coherence. Enforced references require a live matching parent;
informational references may retain the allocated identity of a dropped parent. MCHG changes
carry their expected predecessor and live-assigned resulting catalog version. Recovery checks
the complete atomic catalog chain before applying any row, sequence or catalog effect, preserving
version gaps from rolled-back DDL. DROP TABLE carries its MCHG definition too.

The manifest names the catalog tree, not a JSON blob. Reachability checks child depth and
summaries plus contiguous fragment offsets, and reclamation retires every old index/data page.
The native reader/writer/manifest/commit-body development selectors are 8/8/11/8; older unpublished selectors
refuse. The released 1.0 format has no supported predecessor yet. Trigger family20 now carries dialect-versioned bodies and stable OLD/NEW/target dependencies
(body30/binding31/column32). Definitions and CREATE/DROP lowering persist through WAL and
checkpoint. A write whose event can reach a stored trigger, or a referential action the ordinary
path does not run, goes through the native command runtime (see "Ordinary native SQL row
triggers"): FOR EACH ROW BEFORE/AFTER bodies in PostgreSQL trigger-name and FK order, one further
cascade level (54001 beyond it), and whole-statement rollback. FOR EACH STATEMENT and transaction
control in bodies are syntax refusals. RETURNING/conflict/MERGE roots, volatile/FTS/init-plan
inputs, auto-increment domains without native preflight, parameterized or growing
CHECK/generated workspace, and multi-set grouping in body subqueries refuse with typed 0A000;
a preparation whose metered memory need exceeds the cap refuses with 53200. Rule admission
walks stable trigger target IDs and referential edges with event, assigned columns and remaining
body budget; informational update-follow edges and generated keys are included. Unrelated writes
keep their existing execution path. FTS declarations persist without making an index ready. Snapshot catalog frame
adapters are a separate integration step over the same portable MCAT stream.

### Relational catalog and managed migration

Columns retain named type IDs, closed text restrictions and default/generated expression
dependencies, including named types in casts erased by constant folding; CHECKs retain their
column IDs and expression dialect. Views retain inferred output
descriptors, base table/column, view, enum and sequence dependencies. Compatible replacement
preserves the view ID; drops refuse live dependencies, including native FTS column bindings. Definition binding includes unused CTE
bodies and both recursive arms without executing them. Explicit stable enum-to-text casts
refuse stored generation; implicit assignment follows PostgreSQL’s separate coercion rule. The codec validates ordered dependencies,
references, ownership and cycles before exposing stored definitions. Semantic extension fields
may be absent but, when present, carry the required wire flag; they are never display extensions.
The required effective-FK-action field first selected reader7/manifest8/commitBody6;
FTS publication advances the native manifest/WAL selectors below, retaining reader7 for MCAT. This changes only
unreleased development formats; the first released1.0 writer starts the supported chain.

`composeEngine().migrate()` is the owner-local schema bridge. It uses the existing schema planner
and one write transaction, checks an optional expected catalog version under the writer lock,
and preserves unmanaged objects. The transport client is not a second migration implementation.
Native ALTER keeps stable column IDs, frozen missing values and old snapshots. A new-schema write
starts another memtable; publication always writes each memtable's original physical columns.
NOT NULL validation reads only live validity bits. Sequence adoption reads only its integer
column, and DSL counters advance past explicit safe integer values. SQL SERIAL and BY DEFAULT
IDENTITY use PostgreSQL sequence semantics instead. Restart uses the existing durable reservation
horizon; unused reserved values may be skipped after recovery.

The catalog-stage SQL/DSL definition and query differentials use PGlite; its native
TableWriter/persistence tests are separate from the generated SQL DML execution suites.
ALWAYS identity is retained and enforces DEFAULT versus explicit assignment. Unsupported
identity options refuse with 0A000 instead of losing the clause.
Named enums that shadow an underlying built-in `pg_type` name require SQL namespaces and
explicitly refuse; quoted aliases such as `"integer"` retain their separate enum identity.
Named types accept at most 65,536 labels (the current two-byte native sort rank), each at
most 63 UTF8 bytes. A wider type explicitly refuses rather than truncating a sort key.
SQL's separate statement/token limits also apply.
Type/generated rewrites, new row constraints during ALTER, and backfills the literal lowerer
cannot represent remain explicit refusals. Portable catalog/sequence capture is implemented below; trigger/FTS snapshot reconstruction still refuses explicitly. Native FTS
scan/definitions are integrated, while its durable postings publication remains separate. No released next/ format exists yet; this is not freeze readiness.

### Commit encoding under the cap

Commit encoding has a separate, fixed 6 MiB minimum, admitted before the engine runs. It charges
buffer capacities before allocation, counts old and new buffers during growth, and returns each
ownership charge once. The bound includes reusable column/body writers, sequence scratch, frame
and queue metadata, a joined append buffer, headers and bounded temporary codec objects. A small
catalog change uses one preflighted exact MCAT record buffer, without JSON stringification. The queue's 1 MiB bound
counts frame metadata as well as payload; its caller waits for the storage drain when full.

Small commits retain the single-buffer codec while their body and estimated temporary workspace
fit about 512 KiB. Staging remains the preferred path where eligible. Other large commits encode
the same current-version body through bounded byte windows into one existing multipart frame at a time.
Windowing preserves the frame envelope, row-column encoding and effect order. A partial
multipart prefix never advances the appender's acknowledged transaction boundary; recovery drops
it under the ordinary scanner's rules. This path streams directly and creates no spill files.
Any future spill must use the owner's temporary spill service and remain outside recovery.
The write-side input charge ends when `StoreSession.appendLog()` resolves. IndexedDB's queued
copies (up to its 4 MiB batch) are storage's to charge and backpressure; B1 owns that separate
accounting fix. Write-side ownership tests do not certify those adapter copies.

Unordered deletions can use an in-place row-order index whose capacity is charged before allocation
through one progress loan bounded by the governor's reserve. It is freed and repaid before the
commit finishes. Beyond that index bound, the encoder uses a bounded rank walk; its performance
on very large unordered deletions has not been measured. Stream counting, ordering and encoding
use the worker's shared task clock and check cancellation after task yields. Close settles their
writer before releasing its inputs and grants, including a commit still counting before append.

`SequenceAccess.next/set` returns a number synchronously while the queue fits, or a Promise under
pressure or behind a streamed commit. It waits only for the log to drain, never for memory: the
statement that asks may hold all of it (memory/README.md "Waiting for the caller"). Callers await
it before reading sequence output. The testing interpreter does this inside every row of a batched INSERT as well as standalone calls. It checks
cancellation before resuming the input walk after a pressure wait. Strict
value delivery still waits for the returned LSN's durability. Changing the sequence reservation
policy is separate work; the existing adaptive blocks remain unchanged.

The generated low-cap commit suite compares actual buffer ownership with grant allocations and
the governor peak over memory and the IndexedDB fake, compares codec bytes (including large
catalog defaults and owned-sequence BigInt tags), and checks durable reopen. Multipart power-loss cuts cover incomplete and complete-but-unacknowledged bodies and a
later write. Separate probes cover queue backpressure, batched sequence evaluation and close while
counting. `scripts/write-commit-bench.mts` isolates prepared 10k-row commit CPU; the single-insert
lane remains in `scripts/write-insert-bench.mts`. These tests and local component measurements do
not certify physical-disk performance or the Gate D RSS limit; those require the native lane.

## Cross-track interfaces (owned by the implementing track)

These integration interfaces are deliberately not frozen here. Each is the first deliverable of
the track that implements it, reviewed adversarially before the consuming tracks build on it
(lead ruling on review A1-3 finding 2):

| Interface                                                                                                     | Owner                     |
| ------------------------------------------------------------------------------------------------------------- | ------------------------- |
| Owner/client protocol: messages, request identity, step-down, liveness                                        | B5 ownership              |
| Executor entry: `PhysicalPlan` + parameters + snapshot + grants → streaming columnar results                  | B4 executor               |
| Extent allocation (free space from the root) and the data writer's lifecycle                                  | B1 storage                |
| Key-index lookup, range and batch APIs; `modify` (row ids, conflicts, RETURNING); snapshot and catalog access | B3 write path + key index |

`SnapshotReleasedError` and the snapshot type live in `access/snapshot.ts`; `FetchRequest.snapshot`
is access's `Snapshot`.

## Rollback and in-flight publication

Rollback can revive a partially full frozen memtable only when no flush of its table is in
flight. A flush keeps its inputs immutable through publication; later inserts use a new
memtable. `write/freeze-rollback-race.test.ts` holds publication across rollback and subsequent
inserts over memory and simulated IndexedDB, then checks their rows through durable reopen.
It also checks non-unique index results. The PostgreSQL write differential retains every seed
and step under the real task clock and forced third/seventh-check yields, so publication races
are exercised without requiring host contention.

A frozen input can contain committed rows and an earlier statement's pending index tombstone.
The flush boundary waits for that transaction to commit or roll back; a pending marker is never
passed to the log's durability barrier as an LSN. `write/pending-flush.test.ts` generates both
statement boundaries, commit and rollback, publication and reopen on both simulated stores.

Index probes consume completed asynchronous metadata and block reads directly. They do not
require a later synchronous cache hit to make progress. `write/async-probe.test.ts` checks
uncached reads, continuation buffers and older pins through visible deletions.

If a key allocation fails after several puts or tombstones, rollback removes that completed
prefix in every index. `write/partial-delta-rollback.test.ts` injects budget and native faults
in primary, unique and non-unique indexes over both stores, then checks retry and durable reopen.

## Streaming index ranges

Ordered range cursors merge one head per durable run, memtable delta and visible staging run.
While a run's next entries come before every other input's, they leave without the heap, and a count
passes that stretch of the block by a search for its end (`skipBefore`, `write/range-input.ts`).
They stop when the caller's output fills. `IndexCursor.skip(n)` advances the same visibility
merge without producing locators and returns the number skipped. A primary-index coverage
witness (stored entry count equals stored live-row count) proves that its runs contain distinct
puts only; staged own-put runs have the same property. Full snapshot visibility, both range
bounds, and strict separation from competing heads are also required before counts can replace
the visibility merge. Such whole runs are skipped without reads. In an inline-key run
(encoding 1) whose primary-key columns are all non-null and fixed-width (bool, int32, date,
int64, time, timestamp, float, uuid, interval), every entry has one size `e` (u16 offset,
key-length varint, key, row id, flag), so verified directory lengths give exact page counts
(`2 + e*n` bytes per block). A skip reads only its landing block, including a later skip that leaves a partly
consumed block. Keys wide enough for overflow encoding (2) are resolved entry by entry. A run
bounded by staged visibility (a savepoint rollback leaves stored puts past the visible prefix)
counts entry by entry instead. A unique index on a current-write-prefix view
(`Statement.readOwn()`, the check view) never skips by counts: its statement's puts are not
yet checked for uniqueness, and only the ordinary merge raises on a duplicate key. Other
certified runs drain one block at a time; other inputs use ordinary version resolution. No stored-format change is
needed. The admitted executor PK-order OFFSET route calls `skip` and fetches payloads only
for surviving locators. Memtable order is maintained by writes: an ordered
append prefix is implicit entry ids, and out-of-order entries use charged leaves; the first read does not collect keys or build a permutation. Run cursors read fences and
block references lazily and decode one reusable block per input in either direction. A run's
min/max key is a heap sentinel until that run can affect output. Directory positions are scalars:
unbounded ASC decodes references directly; DESC and bounded seeks use record offsets in the
shared cache. Neither Bloom directories nor Bloom filters are loaded for a range. The run
format and stored Bloom bytes are unchanged.

A cursor owns an admitted write-side grant for its heap, heads, key buffers and
a fixed read credit for one format-bounded directory blob. Verified directory bytes and parsed
record offsets stay in the extent space's shared governed cache; attaching the descriptor
charges its full capacity before allocation. No cursor copies a directory or keeps a reverse
partition array. Warm bounded seeks use a binary search; forward unbounded scans keep a byte
offset. A cold parsed-index fill reads each needed blob once and walks its records in slices on
the shared task clock. That cold work is linear in directory bytes/records. Cache admission may
be refused under pressure: a leased, sliced scalar scan then preserves progress without making
a private index. Repeated cache misses can repeat this cold work. Admission remains independent
of key count and waits under temporary pressure. Close cancels admission and
reads; an in-flight call settles before its scratch and the snapshot's last pin are released.
The shared worker task clock slices both skipped versions and metadata decoding. Range membership
uses the same prefix-bound rule in `access/key-index.ts`; visibility uses the captured view bound.

`write/range-cursor.test.ts` compares the stream against the retained eager reference across
memory and simulated IndexedDB, ASC/DESC, ranges, deletes, statements, staging and older pins.
It checks actual prefix work, cold-read close, admission pressure and native-buffer precharge.
`write/range-cardinality.test.ts` keeps run count fixed while varying keys and records cold
indexing separately from warm first-output work. `write/range-navigation.test.ts` checks
shared fills, cancellation and cache refusal; `scripts/write-navigation-lifetime.test.ts`
uses native WeakRefs while a cursor remains open to prove eviction releases index payload.
`scripts/write-range-bench.mts` measures first-page CPU in interleaved eager/streamed rounds;
its memory-store results exclude payload fetch, SQL, owner transport and real disk latency.

## Dependency rules

`dependency-rules.test.ts` enforces these. Representation-neutral leaves may not import either
engine. `src/date-value.ts` supplies captured Date intrinsics to both engines, and
`src/numeric-input.ts` supplies the integer input and NUMERIC modifier checks shared by the
SQL front end and `next/`.

- Nothing outside `next/` imports `next/` until cut-over.
- Inside `next/`, each module imports only the layers below it:

  ```text
  types/temporal ← vector ← memory ← exec
  types, hash, vector ← keys ← exec, write
  hash ← storage ← format ← write
  vector, keys, storage, format, memory ← access ← exec, write, lower
  hash, storage ← spill ← exec;  vector ← ir ← lower
  types, hash, vector, keys, storage, format, memory ← page ← exec, write
  owner ← everything;  testing ← everything
  ```

- Non-test sources use old code only through `import type`, except in the bridge modules:
  - `lower/` may call the front end (parser, catalog rewrites, optimizer);
  - `owner/` is the composition root;
  - `testing/` holds the differential adapter.
- `write/` also imports `exec/pipeline.ts` for the shared worker task clock and task yields
  (R23.5). This is the only write-to-exec dependency: retirement and merge slice checks use that
  clock, and every write task yield stamps it through the shared scheduler. Publication, table
  and merge entry never reset it. Cached metadata promises do not begin a task.
- The executor never calls the front end.

## Contracts and their invariants

### Types (`types.ts`, `temporal.ts`)

- Every value has an exact physical type:
  - int32 (SMALLINT, INTEGER), int64;
  - float64, float32 (REAL);
  - decimal;
  - date as int32 days, time and timestamp as int64 µs, both on the 2000-01-01 epoch;
  - interval;
  - text, json, enum, array (bytes); uuid.
- No tagged strings.
- Date and timestamp ±infinity are PostgreSQL's int min/max sentinels and never take the f64 fast
  path.
- Collation belongs to expressions, never to stored types.

### Vectors (`vector/`)

- A batch holds at most 2,048 rows and about 1 MiB in total, so wide rows get fewer rows. One huge
  value is a batch of one.
- Arrays are stored as reversible values (`array-value.ts`) and decoded before any operation.
  Values are validated on write and on read: int32 bounds, element ranges, NUMERIC limits, and
  an empty array only as zero dimensions. Far oversized NUMERIC coefficients are refused by a
  bounded bit-width check before text conversion; values near the digit limit still receive an
  exact decimal-digit check. The stored bytes and accepted value range are unchanged.
- int64 is exact. It uses `Float64Array` only when every slot is proven to lie within ±(2^53 − 1),
  and `BigInt64Array` otherwise.
- Decimals have three tiers: int64, then 128-bit limbs, then `bigint[]`. Kernels widen before
  overflow, and spill keeps the tier.
- A decimal vector has one uniform scale, or a scale per slot when values differ. Coefficients are
  never rescaled to a shared maximum; kernels partition by scale.
- `VarlenBuilder` allocates from its grant's held bytes, stops at the batch byte target, admits one
  oversized value alone, and can truncate a partly filled row.
- Garbage under a null slot never raises an error.
- Text stays UTF-8 until output.
- A consumer borrows a batch until it signals readiness, or owns it under an explicit transfer.

### Durable format registry (`durable-format.ts`)

`DURABLE_FORMATS` lists every durable family, version, magic and parent envelope.
`DURABLE_CODECS` lists codec tags; permitted masks define canonical reserved-zero bits.
Raw pages, columns and run parts inherit their directory, body or manifest version.
Unknown versions, tags and reserved bits produce a typed `MINNOW_` refusal. An intact
unsupported native header never means an empty store. Checksum-invalid slots still follow
ordinary dual-slot recovery. Private scratch journals and spill encodings are listed separately;
they are not recovery authorities. Portable snapshot1 has its own container and selectors.

The native root keeps its 16-byte MNRT framing prefix and adds two checksummed u32 fields:
minimum reader at byte16 and minimum writer at byte20. The manifest begins at byte24. The
sequence-high word's bits21..23 select tag7; its upper byte carries manifest12-minus2.
The current capability baseline is reader9/writer9, manifest12, with commitBody8 unchanged.
Root frames fund the extra8 bytes before allocation. Earlier unpublished development roots
are refused; no supported next/ predecessor has shipped.

Both native backends validate the root and native fence capabilities before a takeover.
The durable fence is a40-byte MNE2 record containing epoch, generation, minimum reader and
minimum writer, with prefix and full checksums. Acquisition advances both counters; recovery
of a stranded publication gate advances only the generation. Both counters are positive safe
integers and never wrap. OPFS keeps two512-byte slots in `epoch`; IndexedDB keeps a tight
ArrayBuffer under the existing `meta["epoch"]` key (schema2).

Native owner locks are `minnow-owner:<nameLength>:<name>:<epoch>:<generation>:<reader>:<writer>`;
gate locks prepend `minnow-gate:` to that exact owner name. A stealing opener captures an
identity, takes its gate without stealing it, rechecks compatibility, and targets only that
identity's owner lock. The native fence compares the full expected identity before changing it.
A frozen or revoked opener never retargets a newer identity using an old compatibility proof.
Compatible live-owner takeover remains supported.

Publication waits at most1000ms for the current identity's gate on the publisher's own clock.
If an opener freezes while holding it, the healthy owner claims the next generation's gate
and owner lock, conditionally persists that identity, then publishes there. It switches its
loss listener before the native compare-and-swap; loss of the obsolete lock cannot abort the
new authority, even when notifications arrive late. A failed compare-and-swap loses authority.
The frozen gate can remain held indefinitely without blocking current publication or openers.
Publication is serialized per owner lease. Ordinary queued openers do not hold the current
owner's gate while waiting. OPFS uses read-only native snapshots; where held files deny those,
a snapshot of held identity lock names is only an acquisition hint, still checked by native CAS.

IndexedDB reserves each publication's commit-chain position and captures earlier queued writes
BEFORE gate waiting. Later writes cannot pass the publication or join its earlier batch.
Its strict root transaction compares the complete identity atomically with publication; ordinary
transactions still compare epoch. OPFS validates both slots under exclusive handles before
creating missing files, then records its fence before creating other files. Gate/preflight work
shares the acquisition deadline, including cleanup of a late IndexedDB connection.
Unsupported gates use `DurableFormatError` (`MINNOW_FORMAT_UNSUPPORTED`). Readable but
unrewritable stores refuse too; there is no physical read-only owner fallback. Stale native
identity attempts use `OwnershipLostError` and cannot mutate current root, WAL or metadata.

Every native publisher, including prepaid root frames, emits both selectors. Compatibility
belongs to those outer gates: incompatible nested tags must raise minimum reader, and any field
an older writer cannot fully rewrite must raise minimum writer BEFORE its data or WAL bytes.
`NATIVE_READER_PROFILES` covers required-understanding grammar; `NATIVE_WRITER_PROFILES` also
covers read-optional catalog fields. Both guards run at module initialization before acquisition.
The ledger cannot detect a semantic reinterpretation of an unchanged tag; format review and
supported-writer upgrade fixtures remain required. After the first released1.0 baseline, adding
a writer profile also requires automatic open/load upgrade and a durable barrier before the new
feature is enabled. Merely changing a constant is unfinished. The shipped0.x engine is unchanged.

Under supported outer gates, an unknown nested tag is corruption. Open fully validates what it
eagerly reads (root, manifest, catalog and WAL tail), while data pages remain lazy. A consuming
query, merge, staged checkpoint fold, export or index rebuild must refuse typed before using a
bad value or publishing derived state. Failure preserves the old root/WAL; opening must not scan
the entire database just to look for corrupt data pages. A quiet checkpoint and an index-run
merge need not read unrelated column pages. Generated native corruption cases test the actual
consuming paths, with all containing checksums valid and explicit root/WAL/reopen witnesses.

Page aux is reserved-zero except where the active layout assigns a byte count, dictionary code,
scale or exponent. Nondecimal directories cannot claim decimal specials. HLL dense registers
are 0..23; sparse entries have ranks 1..23 and strictly increasing unique register IDs. These
checks run during the existing parse/copy loop. Scalar payloads beneath NULLs remain don't-care;
sparse versus dense HLL is a packing choice, so both valid forms are readable at any density.
Directory reads validate HLL bodies without allocating registers. Planning does not currently
use their estimates.

Group deletion bitmaps inherit the enclosing group-page version. They store exactly
`ceil(rowCount / 32)` little-endian u32 words, with unused high bits zero. Cache-hit and
async readers validate length and tail bits before creating their owned word copy; malformed
bitmaps raise `StoreCorruptionError`. The writer's bytes and version stay unchanged.

Completeness is checked against an independent source inventory: typed persistence calls
and durable `BlobRef`/`ChunkData` fields must each have an explicit object-kind classification.
A new emission site or reference fails even when its registry entry and decoder adapter are
both missing. Composed codecs are listed at their outer emission boundary; reflective calls
still require review. The inventory changes no production storage API.

`testing/durable-format.test.ts` sweeps real decoder entry points with unsupported selectors
and every reserved bit, checks typed refusal, unchanged inputs and returned charges, and
checks future roots leave native epoch/log/root/metadata images unchanged with zero writes.

### Checksum (`hash/xxhash32.ts`)

- xxHash32 is the one checksum of the new core (log frames, header and root slots, blobs and
  pages, spill pages). It equals the reference XXH32 for any range, alignment and byte order,
  frozen by the published `xxhsum` sanity and string vectors plus vectors derived with the
  reference CLI on both sides of the read threshold.
- The seed is taken as `seed >>> 0` (ToUint32) before any arithmetic, so a fractional,
  non-finite or large number means exactly what `>>> 0` makes of it.
- Inputs shorter than 16 bytes use a separate small kernel; five-byte ordered INT keys use
  one word and one byte without tail loops. These kernels keep dispatch inlinable without
  bringing the stripe loop into each key hash. They preserve the same canonical bytes and
  allocate no buffers. Generated reference comparisons cover short keys, shifted backing
  buffers and nonzero ranges (`testing/reach.ts`'s `XXHASH32_REACH`).
- Inputs of at least `WORD_READ_BYTES` (256) read 32-bit little-endian words through one
  `DataView` per call (R15.8); shorter ones read bytes, which is faster there. Words are about
  2.5–3.5× faster from 4 KiB (about 2 GB/s against 0.6 GB/s); cold page loads, which verify
  every page, rose about 1.4× on text columns. Nothing is cached between calls, so no buffer
  outlives its holder. `scripts/xxhash-bench.mts` measures it by length and alignment.

### Storage (`storage/`)

- Ownership comes first. Acquisition takes the Web Lock, then opens the backend's fence, which may
  be asynchronous (`createSyncAccessHandle` is), with bounded retry and the deadline enforced
  during the open. If the fence stays busy, it fails with `OwnerUnresponsiveError`. A handle that
  arrives late, or after the lock was stolen, is closed, and every failure releases the lock.
  There are two fences:
  - OPFS: the sync handles themselves, held by one context at a time.
  - IndexedDB: a durable epoch record that every transaction checks.
- Every mutation is async and checks ownership in the same step that applies its effect. A fenced
  owner changes nothing.
- The store is four long-lived files: log, data space, and two root slots. OPFS adds the spill
  scratch file, the epoch counter (two checksummed slots, flushed before a lease exists), and an
  owner-private `space-meta` and `space-meta-index` files, all eight opened under the same fence. Extents are reused in place inside the data space.
- `publish` is atomic and durable: it flushes data, then writes the inactive root slot.
- The log has a flush barrier and two header slots.
- **The extent space** (`extents.ts`) is the only caller of the data-space calls and of `publish`.
  - A writer reserves extents, appends checksummed blobs, seals, and either publishes once or
    aborts. Abort frees after in-flight writes and its queued ownership transition finish;
    a crash before publish leaves orphans that open frees.
  - `publish(root, { writers, retired })` is serialized and atomic. Two-generation reclaim: retired
    extents are reused only after the _next_ publish is durable and no pin of an older generation
    remains, so the current and previous roots always read intact.
  - One ownership-transition barrier covers final validation and native publication. Abort,
    discard, seal, relocation and free join it and retain ownership while queued. Synchronous
    `open`/`extend` reservations stay available: they consume tracked holes or contiguous EOF
    and add ownership. Supplied publishing writers have no open builders or active operations.
    Close drains accepted work before releasing the cache; late pin releases do no backend work.
    Audits restart on mutation-epoch changes, including reservations and physical writes.
  - A rejected publish is indeterminate: the space keeps everything allocated and refuses writes
    until the owner reopens.
  - Free space is rebuilt on open from the extents the current and previous roots reach, first
    fit, and released to the platform only as a free tail. Ruling R25: each root references a
    paged, offset-sorted list of its extents (`extent-list.ts`), so open reads the two roots'
    lists (`listedExtents`) and no group root; the audit cross-checks them against the format
    track's full walk (`walk`), as the open does in test builds (`verifyAtOpen`). The write path's
    extent-delta sink, `ExtentListKeeper`, keeps each list incrementally: only the pages a
    publication touches are rewritten, the rest shared (DECISIONS.md "R25").
  - Blobs are at most 1 MiB (larger structures span several), and one read asks for at most 4 MiB.
  - It is the write path's only way to the data space: reads, `peek`, writers, `publish`, pins.
  - A builder can `extend` its extent: in place when the space after it is free, else relocated
    once at seal. Every `BlobRef` carries its extent and its offset within it.
  - Startup: fence → store session → extent space (reads both roots' extent lists) → write path
    (the single log scan and replay) → spill sweep → ready.
  - One cache of encoded, verified blobs, charged to the governor and evicted before anything
    spills. Misses are read in coalesced slabs (gaps ≤ 64 KiB, slabs ≤ 1 MiB) and copied out, so
    eviction frees exactly what it uncharges. Every leased byte is charged to the reader's budget
    until release, or the read is refused with `ReadDeniedError` (borrow, then retry); `peek` is the
    synchronous, uncharged hit path.
  - Implemented in `space.ts` (writers, publication, reclaim, open walk, `audit`) and
    `page-cache.ts` (segmented LRU: a one-pass scan recycles probation and leaves hot blobs).
    `space-crash.test.ts` crashes it at every physical step of a workload and reopens.
  - A reader's parsed descriptor rides on its entry (`attachParsed`) and is charged to the cache
    from attachment until the entry is gone, pinned or not; pinning moves only the blob's bytes
    and overhead to the leases. `page-cache-model.test.ts` checks every charge after each step of
    random operation sequences, concurrent cold reads included.
  - Cached bytes are immutable by contract. Test builds enforce it (`verify-cached.ts`): with
    `MINNOW_VERIFY_CACHED_BYTES=1` (every Vitest suite) or `globalThis.__MINNOW_VERIFY_CACHED_BYTES__`
    (a browser harness, or the define in `vite.library.config.ts` for the browser lanes), a lease
    release and an eviction hash the blob again and throw `CachedBytesWrittenError` if a consumer
    wrote into it. Off, it is one branch on a module constant.
- **The in-memory backend** (`memory-store.ts`) is the file store over growable in-memory files:
  the store of an in-memory database and of the end-to-end suites. It provides no persistent
  scratch space (so `native-boot.ts` pairs it with `MemorySpillService` and a governor-charged,
  fixed-page in-memory snapshot spool).
- **The OPFS backend** (`opfs.ts`: `createOpfsBackend`, `webLocks`) is the file store over real
  sync access handles: the Web Lock, then every handle with bounded retry; a lost lock closes them
  at once; quota signals become `StoreQuotaError` by name, as does a write the platform reports
  short (Chromium returns a bogus count for a write the quota cuts short instead of throwing). It passes the storage kit over
  simulated handles (`opfs.test.ts`), and `browser-tests/next-storage.spec.ts` runs conformance,
  a worker killed during publish, a closed owner tab, the cross-worker fence and spill in real
  Chromium, Firefox and WebKit.
- **The IndexedDB backend** (`indexeddb.ts` over `idb-like.ts`) is the same contract where OPFS is
  absent: the Web Lock plus a durable epoch read inside every transaction, reads included (a stale
  owner that never heard of its lock loss, as after Safari's bfcache, changes and reads nothing);
  byte records of ≤ 256 KiB keyed by offset, kept disjoint, ArrayBuffers only, each with an entry
  in a companion index store, so no read or write needs a cursor over record values
  (`idb-bytes.ts`: Firefox's cursor read the neighbouring record's value and held bulk writes to
  ~6.7 MB/s; now 5× faster end to end). Data/log open reads only the last-record boundaries;
  reads and mutations select needed records from the persisted index inside their transaction.
  No per-record data/log index remains resident. Audit and test-build open validate the full
  physical index (an orphan record, an entry without its record, overlap or a malformed entry is
  `StoreCorruptionError`), in bounded pages without building a resident index. Reads continue to
  refuse a missing or mismatched selected record. Scratch uses the eager block index charged to
  its memory registration. Relaxed writes are
  batched in call order and committed with each barrier (publish, log flush, release, truncate,
  reset) on one commit chain (this assumes each engine's one write-ahead log per database commits
  in order, so a strict commit makes earlier relaxed ones durable; checksums turn a broken
  assumption into a detected corruption, never a silent read: storage/contract.ts); range lists
  of any length are driven iteratively, and a release of more than 1,024 ranges is split into
  transactions of at most that many with a task between them (released space is free, so a crash
  between them only leaves free space to be reused). The log's last
  record is kept in memory while under 64 KiB and rewritten whole by the next commit, so log
  records scale with log bytes / 64 KiB rather than with commits (the tail's buffer is charged to
  the memory registration); truncate and reset move the
  logical end when called, in order with appends. A malformed or exhausted epoch refuses
  ownership; scratch uses native persisted-index lookups without a resident record directory.
  Every acquisition opens its own connection, and every transaction of it runs through one
  serialized chain. Releasing the lease lets in-flight transactions finish (up to 500 ms), aborts
  any left and waits for their abort events (up to 1 s more: past it, the release still closes and
  unlocks but rejects with `ReleaseUnsettledError`, the outcome unknown), closes the connection,
  then releases the lock, and reports how many drained and how many it aborted: WebKit can block IndexedDB for the browser
  session when a worker dies with two chains of transactions in flight on its connection
  (DECISIONS.md "Step-down").
  `sim-idb.ts` simulates IndexedDB as a
  checksum-chained write-ahead log on the simulated disk with IndexedDB's request order, activity
  and clone rules, so the IndexedDB backend passes the same storage kit and extent-space crash
  sweep as the files; the browser suite checks the simulator against real IndexedDB on pinned
  scenarios (`idb-scenarios.ts`) and runs the backend on the persistent profile and in Firefox
  private browsing and a WebKit ephemeral session.
- At scale: an opt-in Chromium run (`MINNOW_NEXT_STORAGE_HEAVY=1`, `MINNOW_NEXT_STORAGE_GIB`,
  default 4) fills OPFS with gigabytes of extents, reopens (the walk, samples, an exact audit),
  reclaims half and refills it in place, then lowers the origin's quota over CDP: a writer fails
  with `StoreQuotaError` and the space takes no more writes (it still reads retained blobs under the
  lowered quota; opened again once there is room, it audits exactly, writes and publishes), an
  oversized publish fails and fails the space, and a new owner recovers exactly the last
  successful root (its round and every blob's coordinates and checksum; finding no root is
  refused) and keeps writing. Chromium refuses even the first megabyte of growth under 32 MiB of
  headroom by `estimate()`, so the run records where the refusal came rather than assuming it.
- Kill campaign (Gate A, `browser/next-storage-chaos.ts`): a worker runs a seeded random workload
  (builders, publish, retire and reclaim, log append, flush, truncate and reset, spill) and is
  killed at seeded request checkpoints (`worker.terminate()`, sometimes a page close); the next worker reopens,
  checks the acknowledged root and every acknowledged log byte, audits exactly, and carries on. The
  worker announces each step and waits for the page's go, and posts when the step's storage work
  begins and returns, on its own channel; the backends post every platform request (an IndexedDB
  transaction once created and when it ends, an OPFS sync call) through a test-only observer. The
  worker numbers every message and atomically claims its number in shared memory before posting; the
  page reads the counter just before the kill and receives every message up to it before it
  judges anything (a message that never arrives fails the campaign), so it knows every
  acknowledgement and failure posted before the counter read. A claim interrupted before posting
  fails the barrier deadline, rather than passing with a missing message; its operation has an
  unknown outcome. What the worker claims after the counter is read is an unobserved tail, its operation left in flight for recovery to find done or not. The
  page is cross-origin isolated for this (`?isolated=1`). Serial terminate kills now use a
  shared-memory park at a real request in the selected phase: the request marker is fully posted
  before the parked flag. The page drains that stable prefix before termination, avoiding both
  the counter/post gap and loss of undelivered port traffic during teardown. Buffered IDB
  writes in the selected phase wait for their real scheduled native batch; batching stays enabled.
  No-op occurrences advance under the original deadline and earn no reach. IDB parks in a
  microtask after the transaction body issues its initial requests, before its end callback;
  OPFS parks before its synchronous call. A kill lands before, inside (a platform
  request open), in the window (begun, no request open) or after a step's storage work. A page
  close takes its expectation at a boundary just before the close. Any failure the workload
  reports, at any time, fails the campaign. On IndexedDB kills land inside each phase's storage
  work. OPFS's storage calls are synchronous: termination stops the worker between JavaScript
  steps, so a kill can take effect after a sync call began and before its end was posted (the
  call itself has returned), never halfway through one; kills are required at each step's edges,
  and the simulated
  physical crash sweeps cover the inside. 50 kills per store and browser in the browser lane,
  1,000 per store in Chromium nightly (`npm run test:storage-kills`), with declared reach
  (`STORAGE_KILL_REACH`, `STORAGE_KILL_EDGE_REACH`).
- Concurrent kill campaign: the same workload as lanes that run at once (two writers with their
  builders, a pinned reader, the log, spill, settling reclaims), each operation still announced and
  given a go at once. A seeded delay arms the next request gate, cycling publish/log/spill/data
  with at least two operation windows open on IndexedDB; at the kill the page stops giving gos,
  so everything the worker does before the kill takes effect was announced, and recovery accepts
  the acknowledged root or any announced one. On IndexedDB kills land with a transaction open
  (one at a time: the backend serializes them per connection) of each kind, beside two to five
  operations in their windows; the reach counts open requests, windows are only reported
  (`STORAGE_CONCURRENT_KILL_REACH`). OPFS's synchronous calls never overlap at a kill (at most one
  is open, and never halfway through), so
  `spill/chaos-crash.test.ts` runs the same workload in Node over the simulated OPFS and IndexedDB
  stores, with every session and spill call's result handed back one to three tasks after the call
  ran, and loses power at a seeded physical step; its reach counts the calls that had run and not
  returned at that step (`STORAGE_CONCURRENT_CRASH_REACH`). The
  workload and recovery live in `spill/chaos-workload.ts`. `npm run benchmark:storage` records the
  storage microbench nightly (docs: reference/testing).
  The worker gate uses 100 ms futex sleeps so the VM can process worker termination between wakes.
  Every wake keeps the worker parked; it does not advance the storage call or change the kill point.
  This avoids an indefinite wait retaining WebKit's owner during teardown.
  Storage kill diagnostics accept `MINNOW_STORAGE_CPU_THROTTLE=4` for Chromium CDP
  `Emulation.setCPUThrottlingRate` on the controller page (reapplied after page-close kills).
  Reports record the rate; this is delayed controller scheduling, not a calibrated disk/worker
  slowdown. The 50-kill default, 1,000-kill nightly counts, reach states and minima are unchanged.
- `select.ts` (`chooseBackend`) picks OPFS where a dedicated worker can open sync handles, else
  IndexedDB only on the private modes' refusals (`SecurityError`, `UnknownError`,
  `NotSupportedError`; other errors propagate), else memory (Safari Lockdown Mode). Before
  creating anything it refuses the pre-reset engine's data (`minnowdb/<name>` in OPFS, or an
  IndexedDB database of the old engine's stores under the bare name) with `LegacyDataError`
  (`MINNOW_LEGACY_DATA`): written by Minnow 0.x; 1.0 does not open it. There is no converter.
  Use a new name or explicitly delete the old database. The first released 1.0 format starts
  the new supported upgrade/fixture chain; unreleased next/ formats are not predecessors.
  The legacy OPFS probe runs even without sync handles. Native IDB inspection never upgrades
  the source, and native OPFS directory inspection precedes any writable handle. Refusal leaves
  old bytes/schema untouched and creates no replacement database. Partial legacy trees are
  refused even if only an acknowledgement file survives; direct native directories admit only
  native file names and file kinds, never unknown contents. A blocked I1 native-open race keeps
  `MINNOW_LEGACY_DATA` and its guidance while the old writer holds its connection. The chooser also
  refuses to open OPFS over this name's IndexedDB store (`StoreConflictError`). Layout
  `minnow-core/` and `minnow-core:<name>`.
- A writer that interleaves many builders (the page format's group writer) passes a `budget` to
  `beginWrite`: each builder stages up to 256 KiB of its own. Without it, alternating page-by-page
  appends cost one platform write per page (measured 2–9× a flush on Chromium and Firefox). To a
  session that keeps its writes until a commit (`keepsWrites`: IndexedDB), a full buffer is handed
  over (`transfer`) instead of copied, and the builder stages on in a fresh one; a session that
  writes at once (OPFS, memory) copies into its file, so the buffer is reused.
- The simulated disk crashes at any physical step. Every write after the last flush may land
  whole, torn or not at all, and may land out of order. It models honest and lying flush.
- A backend is accepted by the **storage kit** (`kit.ts`): the conformance cases together with a
  physical durability sweep. A store that skips its data flush or its log flush fails the kit.

### Log, replay and ledger (`format/`)

- Frames are checksum-chained. A transaction is one or more consecutive frames, numbered by part
  index.
- The acknowledged boundary must match a transaction end exactly: offset, chain and LSN.
- Incomplete transactions are dropped, and recovery truncates the log before appending again.
- Frames are at most 1 MiB; larger commits are multipart.
- Recovery scans incrementally: one frame in memory at a time (`RECOVERY_SCAN_BYTES`, admitted and
  charged before the scan), transactions handed to a sink that stages their parts. If anything
  fails, the sink's staged parts are abandoned and the memory is freed.
- A transaction is an ordered list of effects: DDL, sequence reservations, row changes and a
  request outcome, replayed in order. A table created by a transaction replays that
  transaction's rows.
- The root checkpoints global state at `globalLsn` and each table's rows at its own
  `flushedThroughLsn`.
- A checkpoint that covers a schema change of a table also covers that table's rows through it,
  and replay checks schema versions.
- A transaction too large to log row by row stages its rows and their index runs in a published
  root, then commits with a `publishedRows` frame naming that root and those indexes. Replay
  applies rows and runs together exactly once (skipped once folded or after a checkpointed DROP),
  refuses a mismatch between the frame's indexes and the staged runs or a rolled-back root, and
  drops staging no commit claimed.
- The log must reach every checkpoint the root claims.
- A rolled-back root is detected through the log header's `rootSequence`.
- Commits are exactly-once through a bounded per-client ledger of outcomes, with expiry enforced
  by the receiver (`RequestExpiredError`). A statement inside an open transaction records a
  non-durable outcome keyed by its client, engine session and session generation, which answers
  its duplicates. Ending a generation (`endSession`) drops that session's statement outcomes and
  pending statements only: a late completion is ignored, a retry is refused with
  `SessionLostError`, a pending commit still records, and other sessions keep their protection.
  Standalone queries (reads, `SELECT nextval(...)`) are at-least-once: settled without an outcome,
  so a retry runs again.
- Errors shared across tracks (`OwnerUnresponsiveError`, `RequestExpiredError`,
  `SessionLostError`) are defined once, in `errors.ts`.

### Key encoding (`keys/key-encoding.ts`)

- Memcomparable: byte order gives SQL order, and byte equality gives SQL equality.
- Equality keys (persisted) and sort keys (query time) are separate.
- Persisted index keys are scalar types only. Indexes on arrays and JSON are refused at DDL; those
  types compare through `exec/kernels/structural-order.ts`, which walks two stored values, and group
  and hash-join by an equality key of one query (`keys/structural-key.ts`), which no index stores.
- An enum index is equality-only (its key is the label). ORDER BY enum uses the declaration rank.
- Operators encode a whole batch straight from vectors into a reused buffer (`encodeKeyBatch`). Its
  buffers are allocated from a grant, stop at the batch byte target (one oversized key is held
  alone at its exact size) and shrink on reset; a key that does not fit is reported with its
  required size, and encoding resumes from where it stopped.
- Frozen by golden vectors and generated tests over every encodable type.

### Pages (`page/`)

**Historical experimental writer data loss (B2-p2m).** Rebuild writers before the capacity
clamp could persist wrong values after a page flush when the raw buffer held fewer than 64
rows. The soft 64-row preference exceeded the buffer: scalar copies silently discarded stores,
and an undersized validity bitmap could turn non-NULL input into NULL. Safe intervals and
decimals (safe, int64, or int128 coefficient input) can complete with wrong zero/NULL values;
wide int64 and other flat typed-array copies can instead throw. Dictionary/constant source
forms using scalar copies can also be affected. This concerns the unreleased, unexported
rebuild format, not shipped MinnowDB formats.

For a fixed-width row of `w` bytes, the raw-buffer capacity is
`min(maxRows, floor(rawPageBytes / w))`; the raw-size danger range is `rawPageBytes < 64*w`.
Supported fixed widths are 1, 4, 8 and 16 bytes, so the largest affected raw budgets are
63, 255, 511 and 1023 bytes respectively (for positive capacities). At the reproduced
512-byte budget, the smallest affected supported width is 16 bytes: capacity 32.
A 128-byte encoded-page target initially admits 8 such rows, then the old preference admits
64 into the next 32-row buffer. The encoded-page target alone does not shrink the buffer.
Defaults use 32 KiB raw pages and at most 16-byte rows, so capacity is at least 2048;
default settings cannot reach this defect. A `maxRows < 64` group limit alone also cannot
overrun its buffer, because the entire group stops at that limit.

The clamp prevents new damage. Pages successfully written by those older experimental builds
can contain checksummed, structurally valid wrong values; the current reader cannot detect
or reconstruct the original lost values. Treat affected experimental stores as untrusted
and reconstruct them from an independent source. No automatic upgrade can recover overwritten
values. This format has never been released, so no supported-version migration is owed or
introduced; there is no encoding/version bump. Independent generated type/representation,
flat/dictionary source and all-valid/sparse-null campaigns live in
`page/small-page-representations.test.ts`; the original throwing regression remains intact.

- A column chunk is `[pages][dictionary page][directory]` in one extent; each is one blob of at
  most 1 MiB, and its `BlobRef` carries the extent (R15.1). `ColumnChunk.data` is the chunk's
  range in that extent (offset 0 for its own extent, its place in a pack otherwise); page and
  dictionary offsets are relative to it. The directory lists every page's
  rows, encoding, null count, min/max and checksum, plus the chunk's distinct sketch (a range of
  the directory blob), so pruning and planning never read pages.
- Encodings (`encode.ts` has the selection rules): constant (and all-null), plain, bool bitmap,
  frame of reference at u8/u16/u32 over an int64 base, delta (FOR over successive differences,
  a checkpoint every 128 rows), dictionary codes (u8/u16/u32, or one code) into a
  group-scoped dictionary, and scaled float (float64 exact decimals as FOR integers over 10^e,
  every other value patched with its own 8 bytes, bit-identical; decoded and gathered straight into
  the target, while predicates read an f64 lane the reader materializes on first use and is
  charged for). Every page starts at an 8-byte offset of its extent. Bit-packed FOR
  widths were measured and not adopted: unpacking cost +38% to +659% in the decode kernel and
  +46% to +194% in the pushdown compare (`scripts/bitpack-bench.mts`, 7–20 bits, two runs), far
  past the ~5% a 6% size saving was allowed to cost.
- NUMERIC: a declared scale makes a fixed-scale chunk; an unconstrained NUMERIC keeps each
  value's scale (a per-row section, or one scale per page), and its min/max are normalized sort
  keys (value order, scale ignored, R15.10), chosen by comparing the exact key bytes. Coefficients are stored by the int64 rules when they
  fit, else as 128-bit limbs. A value whose digits, without the point, pass 2^127 − 1 (39 digits)
  is not stored yet: the memtable refuses the statement with 0A000 before the row is in, and takes
  back every row of the statement it already appended, in earlier memory chunks too; `ADD COLUMN`
  refuses such a default the same way (PostgreSQL stores such values; a known gap).
- Large values (`large-value.ts`, R15.4): a text, bytes, json or array value over 64 KiB is stored
  out of line, as consecutive parts of at most 1 MiB (each with its own xxHash32) in the chunk's
  own extent, written straight from the caller's vector through the builder (the writer holds no
  copy: about 0.1 MiB of working memory however large the values). Its page slot holds a pointer
  (offset, length, part checksums) and the page marks the row in a `large` bitmap; such a page
  is plain, and the chunk's dictionary carries on for the other pages. Bounds use the value's
  first 33 bytes and the sketch hashes the whole value. The parts are inside the chunk's data
  range, so the reachability walk reaches them through the chunk and they are reclaimed with it.
  Each page's directory entry records its large-value region (`PageEntry.largeRegion`): it lies
  after the previous page and before this one (pages are in order and never overlap), and the
  page's pointers must tile it exactly, in row order (checked when the page is parsed, one
  comparison per value), so a value can alias neither another value nor a page. A value over
  64 MiB (`MAX_VALUE_BYTES`) is `UnsupportedPageLayoutError`. A group ends before a varlen chunk
  passes `maxChunkBytes` (1 GiB, far below what the directory's u32 offsets address); it always
  takes at least one row.
- Reading large values: `load` reads pages only. `loadValues(from, to)` / `loadValuesOf(rows)`
  load the out-of-line values a decode will reach, charged to the budget before they are read
  (the space's lease), in reads of at most 4 MiB, and kept leased (a decode copies the parts
  straight into the target; no reassembly copy) until `releaseValues`, `release` of their page
  or `close`. Synchronous when every part is resident. A decode that reaches an unloaded one
  throws `ValueNotLoadedError`; `varlenBytes` and `gatherBytes` count full value lengths, so a
  caller can size batches first. Values read together share one lease, charged until the last
  of them is released; a release while a load is in flight wins (the load gives its holds back,
  and a later load reads afresh). A consumer that can stream uses `valueParts(row)`: one
  verified part (≤ 1 MiB) held at a time, whatever the value's size. `close` ends every stream
  and releases what it holds. A stream may yield verified parts before a later part fails: a
  failed stream is wholly invalid, and its consumer must discard what it got; `loadValues` (and
  so every decode) verifies every part first. `scripts/large-value-bench.mts` measures it.
- Floats: min/max follow PostgreSQL's order (NaN above +Infinity): max is NaN when any NaN is
  present, both are NaN only when no other value is.
- gzip is a second stage only maintenance compaction applies (writer option `gzip`; never a
  memtable flush), to varlen and uuid pages ≥ 16 KiB that halve. Readers keep gzip pages inflated
  in the `InflatedPageCache` (charged at inflated size, evictable when unpinned), so a page
  inflates once per cache residency and a cached one loads synchronously (R15.5).
- `GroupWriter` writes through the caller's `ExtentWriter` (R15.2): small chunks are packed into
  one shared extent at `finish`; a larger chunk opens an `ExtentBuilder` sized from its bytes per
  row, appends each page as it is encoded and calls `extend` when it runs short. Memory per
  column is about one raw page (32 KiB) plus its sketch and small-chunk pages; dictionaries are
  bounded and charged apart. Everything is charged before it is allocated (a 200-column text
  group peaks at about 10.6 MB without dictionaries).
- `ChunkReader` is the executor's `ChunkPages` over the space's `ExtentReader`. The space
  verifies each blob's checksum once; the reader parses (structural checks) when it loads a page.
  `open`, `load` and `loadDictionary` are synchronous when everything is cached. Concurrent loads
  of a page share one read; `close` is final, and loads still in flight reject with
  `ReaderClosedError` after giving back what they read. Every byte held (pages, inflated pages,
  the parsed directory) is charged to the reader's budget until `release` or `close`.
- Decoders write into caller-owned vector buffers, with no JS strings and no per-value
  allocation: by range, by selection (late materialization), or as dictionary codes. A page
  flagged `safe` is rechecked when decoded into f64 unless its int64 or decimal header bounds every
  value (interval pages are always rechecked).
- `memory-extents.ts` is an in-memory extent space (writer, builder with `extend`, verified and
  cached reads) for tests and benchmarks; `scripts/page-format-bench.mts` measures the codecs
  against today's block format.

### Predicates on encoded pages (`page/predicate.ts`, `page/select.ts`)

The read-side pushdown the executor's scan uses; four calls and one helper:

- `reader.compilePredicate(predicate)`: one column compared with constants (`=`, `<>`, `<`, `<=`,
  `>`, `>=`, `in`, `between`, `isNull`, `isNotNull`), compiled once per chunk into intervals in
  the column's order. Null when the type or operator is not pushed down (interval, json, arrays,
  mixed-scale decimals, enum ordering): the caller evaluates it on decoded values. Constants are
  in stored form (integers as bigint or number, decimals as `{coefficient, scale}` or a special,
  text/bytes/uuid as bytes).
- `chunkMayMatch(compiled, rowCount, chunk.statistics)` prunes a group; `reader.pagesMatching`
  lists the pages a range needs (load only those). Statistics prune only when they prove no row
  qualifies; absent or differently shaped statistics never prune.
- `reader.select(compiled, from, to, out)` writes the qualifying group positions (`Uint16Array`,
  ascending) of loaded pages without materializing values: dictionary pages test codes against a
  bitmap of matching dictionary entries built once per chunk; frame-of-reference pages compare
  stored deltas with bounds moved into delta space once per page; plain int32, float, bool and
  varlen pages compare in place. Delta, plain int64 and decimal pages decode into a reused
  scratch and compare word pairs or 128-bit limbs. Row loops do no BigInt work: bounds become
  numbers once per page, and the dictionary-code bitmap once per chunk. `reader.refine(compiled, rows, …)`
  narrows a selection (in place allowed), for conjunctions across columns.
- Semantics are PostgreSQL's: NULLs never satisfy a comparison; float NaN equals NaN and sorts
  above +Infinity, −0 equals +0; decimals compare exactly (specials −Infinity < finite <
  +Infinity < NaN); text, bytes and uuid in byte order (C collation).
- Selection-aware decode: `gather` decodes only the selected rows of the other columns; at or
  above `DENSE_SELECTION` (40 %, measured) of a span, `prefersDense` says decode the span with
  `decodeRange` and keep the selection instead.
- Every dictionary page's codes are checked against its chunk's dictionary once, when the page
  is validated (`checkDictionaryCodes` in `parsePage`), so select, refine, gather and decode all
  rely on the same check.
- The dense path: `reader.selectMask(compiled, from, to, mask)` writes a 0/1 `Uint8Array` (null
  rows 0) without building positions, for a fused, branch-free filter and aggregate over dense
  decodes (`decodeRange`) of the aggregated columns (`sum += value & -mask[row]`). Bytes beat
  Uint32 bit words for such a consumer (measured: both ≈ 3 ns/row to write; int sums 2.8 against
  5.4 ns/row, f64 sums 3.2 against 4.2).
- Memory: no per-row allocation. The code bitmaps and the decode scratch are charged to the
  reader's budget and returned at `close`.
- `scripts/pushdown-bench.mts` measures it on the W1M table's columns against decode-then-filter.
- Dictionary translation: `reader.translationMap(intern)` maps the chunk's dictionary codes into
  the query's id space (`map[code] = intern(entry bytes)`), so text GROUP BY and join keys agree
  across groups without strings. Built once per reader and interner at O(dictionary), charged
  (4 bytes per entry) until `close`; null for a chunk with no dictionary. A dictionary never has
  more entries than the rows it codes: the writer keeps a page dictionary-encoded only while its
  codes and new entries cost no more than the plain page, so a group of mostly distinct values is
  stored plain, and a map never costs more than the rows it replaces.
- The page-stream half of a full export (the page benchmark, not the real table scan) reads with
  `ChunkReadOptions.once` (storage `ReadOptions.once`, `PeekOptions.once`): nothing it misses is
  admitted to the page cache, nothing it hits is promoted or reordered (synchronous peeks and
  pins included: an entry only one-pass leases pin keeps its place and last use), a
  directory it parses or a gzip page it inflates is not admitted to its cache (reusing a cached
  one leaves its eviction order alone: `BlobCache` one-pass pins), and it attaches no
  descriptor (the space also refuses one whose bytes are not the resident entry's own). So the
  hot working set stays and memory stays flat: the bench's hot set, protected and outside the
  export, survives whole when everything but its size is evicted afterwards (a promoting scan
  loses all of it). `reader.pagesAhead(from, to, bytes)` names a batch's pages plus the next ones
  within a byte budget, so one load call reads ahead and the space coalesces neighbours (6× fewer
  platform reads at 256 KiB per column). Pages behind the stream are released as it moves on.
  `scripts/export-bench.mts` over files on disk (`export-bench-build.mts`, the real file store,
  page cache and governor), 200 columns: decoding from the page cache runs at about 1M rows/s at
  W1M; through the file reads 94–131k rows/s on table copies not read since they were written
  (not verified cold in the OS cache) and 230–420k on a copy just read, on this host (load
  12–26), readahead giving 1.4–1.9×; W5M (5,242,880 × 200, five byte copies of W1M) completes at
  168k rows/s with peak RSS 126 MiB and heap 29 MiB above the baseline. Without `once` the same
  W1M export keeps 404 MiB in the page cache and peaks at +503 MiB RSS.
- The same export on OPFS in Chromium (`browser-tests/next-export-bench.spec.ts`, opt-in
  `MINNOW_NEXT_EXPORT_BENCH=1`, which also turns the cached-bytes guard off for its run): the
  table is written through the OPFS backend in a worker (W1M × 200 plus one group the export
  does not read, 1,138 MiB; 4 groups generated, the rest byte copies), and every pass streams
  1,048,576 rows in a fresh worker. Cold means the profile's OPFS files were synced and dropped
  from the OS page cache (`dd iflag=nocache`, checked with `fincore`). Two runs on this host
  (load 13–18): cold 103–127k rows/s without readahead, 116–207k at 256 KiB per column,
  129–144k at 1 MiB; on later passes whose OS-cache residency was not controlled (76–95% of
  the files resident; the bench now primes and verifies a warm pass, review B2-p2h #3)
  123–141k, 162–225k, 121–224k; from the page cache (decode only) 0.6–1.2M. Readahead cuts platform reads from 49,013 to 8,094 (256 KiB) and 6,819
  (1 MiB); 256 KiB is the default. It is not disk-bound: dd reads the same file at 1,119 MB/s
  cold, the export 110–241 MB/s, and loads take 68–79% of a pass warm or cold. A warm pass's
  CPU profile: `PageCache` miss handling 29% self time, the sync access handle's `read` 9%,
  xxHash32 11%, decode about 20%. Memory with `once`: renderer RSS +96 to +157 MiB over the
  value before the pass, the worker's JS heap at most 28 MiB, governor peak 53–78 MiB; without
  `once`, +621 to +656 MiB and the hot set is lost.
- The export's read path (increment 9). Measured first: a warm W1M pass spent 0.39 s in the
  platform reads, 0.64 s copying 57,452 blobs (1.1 GB) out of the shared slab with `slice`,
  0.65 s in xxHash32 and 0.12 s in entries and planning; a cold one 6.25 s in the reads alone
  (176 MB/s from a device dd reads at 1.1 GB/s), because each column read its own 256 KiB
  window, so a batch made 200 strided synchronous reads. Now:
  - the writer starts every page, dictionary page and directory at an 8-byte offset of its
    extent (up to 7 zero bytes before it; directories allow the gaps), so a page read together
    with its neighbours is viewed in place;
  - a one-pass read's misses (storage `#readPrivate`) are read into one buffer per slab that its
    lease alone holds (slabs up to `MAX_READ_BYTES`), every blob a verified, aligned view of it:
    no copy, no `Entry`, no shared slab; the lease is charged for the blobs and the gaps between
    them and gives both back on release;
  - `ChunkReader.loadTogether` loads several readers' pages through shared reads in address
    order, and the export stream's row window (`windowBytes`) loads every column's next rows at
    once, so a group is read as a few large reads per column instead of one per batch.
    In Chromium on OPFS (1M × 200, interleaved runs on a host giving the worker about half a
    core): the miss path fell from 29% to 5% of a warm pass, the sync access handle's `read` is
    now the largest item (28%); per CPU-second of the export worker, warm 330–376k rows/s with a
    64 MiB window (per-column 328k), cold 200–320k; wall rows/s on this host 105–297k cold and
    119–344k warm, renderer RSS +125 to +172 MiB at 64 MiB (one earlier run reached +268 MiB,
    not profiled; released one-pass buffers waiting for the collector are the likely cause).
  - One-pass page buffers are pooled (`ReadOptions.reuseBuffers`, increment 10): a one-pass read
    of pages packs its slabs into one pooled buffer (power-of-two sizes from 64 KiB to 16 MiB),
    charged whole to its lease (overlapping references refund their excess initial charge); on
    release the buffer returns to the pool, charged to the cache
    while idle (at most 64 MiB, evicted first, dropped when the governor refuses) and poisoned in
    test builds. Readers ask for it for page loads only, never a dictionary or a value they hand
    out past its lease: an inline `valueParts` stream retains the page's shared read lease until
    its next step, return or reader close (the whole buffer stays charged). Peeked/inflated pages
    without a lease use a charged value-sized copy. At 1M × 200 on OPFS, renderer RSS +104 to +172 MiB over 22 passes in two runs with the
    pool, +75 to +251 MiB over 11 passes without it (on a 262,144-row table, where the collector
    keeps up, the pool's idle 64 MiB makes it +76 to +124 against +45 to +98).
  - The nightly browser-performance workflow runs the export bench (`npm run benchmark:export`,
    1M × 200, five cold and five warm rounds per configuration) and records rows/s, the worker's CPU seconds and rows per CPU-second, RSS, worker
    heap and pool residency per pass in `export-bench.json`; nothing judges it yet. Locally, the
    export is compared per CPU-second too; host scheduling and memory reclaim can dominate wall time.
- Reproduce increment 10 comparisons with `scripts/gather-bench.mts` (finite float64 gathers,
  all-word / Number-only / production NaN-only copies) and `scripts/export-compare.mts --dir
~/.cache/minnow-export` (the whole file-backed page export against p2i on identical stored data).
  Both use at least five interleaved rounds in fresh processes and print CPU and wall medians,
  min/max spread and every sample; the export also records sampled RSS. The file comparison uses
  one untimed priming pass per variant, keeps the OS cache, and does not establish the cold OPFS Gate A target. Number-only is a finite-input
  comparator: NaNs still require raw copies to preserve their bits.
- Export phase profiling (`MINNOW_EXPORT_PROFILE_ONLY=1` with `MINNOW_NEXT_EXPORT_BENCH=1`
  on `next-export-bench.spec.ts`) runs a cold and a warm Chromium/OPFS profile, then unprofiled
  references. `MINNOW_EXPORT_ROWS` selects the rows (default 1,048,576), with 200 columns.
  Root open, worker imports, dataset construction and the hot-set audit are outside the timed
  export; this mode skips hot-set prefill entirely. Cold file residency is recorded; warm still
  requires at least 98% residency at its start, not a promise it stays resident under pressure.
  - The wall phases are synchronous `readDataInto` (native read/wait and validation), target
    decode, window/buffer planning and release, and residual directory/page load work (checksum,
    parsing, allocation, GC and coordination). Raw CDP CPU profiles are attached to the HTML
    report; thread CPU at CDP profile boundaries excludes setup, with clock-tick/notification
    latency. The wall counters are cross-checked against platform reads and batch decode calls.
  - Decompression is zero for these uncompressed flushed pages (the profiler refuses gzip
    pages rather than silently misattribute them). Gather and row transfer are not exercised:
    this bench range-decodes reusable column buffers and sends only its summary back. It is the
    page-streaming half, not a SQL/result-transport Gate A certification.
  - `MINNOW_EXPORT_COMPARE_STREAM=1` runs five interleaved cold/warm attempts per loop version,
    without CPU profiling. `MINNOW_EXPORT_BASELINE_COMMIT` (default `18548e34`) freezes only the
    old export loop; both versions use the current engine and both loop modules are imported
    before timing. This checks disabled-probe overhead, not an arbitrary engine change.
  - `MINNOW_EXPORT_VARIANCE=1` alternates nine cold/warm pairs (reversing order each round).
    Each pass records read sizes, backing-buffer sizes and timings, pending promises versus
    synchronous read concurrency, cache/pool/governor samples, file residency, host load and
    Linux CPU/IO/memory pressure and reclaim counters. Chromium timeline traces attach the
    exporting worker's GC pauses between user-timing marks; GC overlaps the wall phases and
    must not be added to them. A benchmark-only compiler wrapper times xxHash separately (it
    lives in the residual load phase). No checksum timer is shipped in the engine.
  - The native read timer excludes xxHash. One-pass page loads already read into leased pooled
    buffers and verify their views in place; OS cache residency does not switch on a blob copy.
    OPFS sync reads block this worker, so outstanding promises do not mean concurrent IO or
    decode/read overlap. The row window is also capped at one group, even when configured larger.
  - `MINNOW_EXPORT_READ_COMPARE=1` tests a benchmark-only 8 MiB read-call candidate against
    the current 4 MiB bound, five interleaved cold/warm rounds. Both use the existing 16 MiB
    maximum pool class and 64 MiB idle cap, with normal lease charging. The isolated
    `scripts/read-batch-bench.mts` runs full read/verify/release over contiguous and gapped
    ranges in memory, with CPU/wall samples and charge checks. The candidate does not change
    the engine's bound: fewer calls alone are not evidence of a faster export.
  - `MINNOW_EXPORT_DEPTH_COMPARE=1` compares retaining one versus two whole groups, five
    interleaved cold/warm attempts each. Two groups are opened and prefetched before decoding
    the first; their existing shared leases pay for both groups until release. It does not
    create IO overlap on a sync handle. The default stays one group. The isolated
    `scripts/readahead-bench.mts` runs the actual page-export loop and PageCache over a wide
    fixture outside IO, checks row/charge totals, and reports five CPU/wall rounds. Its memory
    peak is only the cache handle; the OPFS comparison reports the full governor and RSS.
- Scan/transport mode: `MINNOW_EXPORT_SCAN_COMPARE=1 npm run benchmark:export` runs five
  interleaved cold/warm attempts of the page stream and B4's production Executor/result path.
  `MINNOW_EXPORT_SCAN_COLD_ONLY=1` keeps five cold attempts of each historical control mode.
  The nightly `export-scan-bench.json` now uses `MINNOW_EXPORT_OWNER_API=1` instead: five cold
  real-API exports on one owner, recorded without a threshold. The governor cap
  is 512 MiB for both modes and is reported; its counter is not an RSS bound.
  - `scripts/browser-perf/page/executor-export.ts` prepares a real scan plan with `createExecutor`
    before timing. `execute` owns admission, TableScan, ResultSink and ResultChannel; frames use
    the unchanged owner transfer policy, real MessagePort delivery and cumulative client credits.
    This executor-only helper is the historical control. Production API measurements use
    `MINNOW_EXPORT_OWNER_API=1`, described beside `exportStream()` below. Execution defaults are used, including
    the compiler's terminal full-scan window policy. The bench does not override scan windows,
    output ownership, batch targets or result framing. Fixture preparation/SQL/catalog/root reads
    and client row-object construction remain excluded. Generated `executor-export.test.ts`
    histories check actual factory preparation, all transferred values, multiple groups, sparse
    NULLs, genuine >64 KiB values, delayed credits, storage survival and returned execution charges.
    The production sink keeps eligible UTF-8 dictionaries as copied codes and per-stream owned
    deltas, applied by `StreamDictionaries` before client access. Dictionary bytes and registry
    entries share the existing 1 MiB stream cap; subsequent dictionaries fall back to flat varlen.
    Registry entries use ordinary result-grant capacity, so a delta frame can return its progress
    loan before the stream ends. Dictionary pages and borrowed codes never enter a transfer list.
    A direct terminal full scan decodes tight dedicated output into the result grant.
    Only explicit recycling exports double its owned batch target, bounded by
    the existing result credit window (2 MiB at the default cap/window). This amortizes wide-column
    allocation without changing the 2,048-row limit. Ordinary results, other producers and
    consumer pipelines keep their existing target;
    copying fallbacks retain conservative frame row capacities. The sink
    adopts only buffers explicitly named by that source's detach permission and charged to its
    own grant. Before returning the source token (and its query dictionary references), it
    reclassifies the dedicated buffers into a frame charge in the same result grant. That charge
    survives until frame credit; a refused optional reclassification keeps the copying path. Capped dictionary columns and other
    ineligible columns are copied into the same frame. The owning sink admits dictionaries
    before source sizing: accepted columns decode to dedicated codes, refused ones directly to
    dedicated UTF-8. Each group's decision stays fixed across sizing, reservation and decode,
    so the batch target reflects its wire form. A reserved dictionary id is published only with
    its first owned delta; cancel/end returns unused registry charges.
    If the complete batch exceeds the frame
    byte or row limit, the ordinary copying splitter remains in use. Identity/computed projects
    retain that safe copying path. A terminal scan may fall back to ordinary borrowed decode
    when the result budget refuses even one dedicated row, preserving progress loans.
    `testing/result-owned.test.ts` checks source/client equality, mixed ownership, foreign grants,
    selections, row limits and cancellation; `testing/result-owned-bytes.test.ts` checks exact
    transferred buffer identity and bytes across all native layouts, including NaN payload words; the real executor bridge observes cached and pooled
    PageCache buffers through actual transfers, with poison verification off.
    Generated `testing/result-dictionaries.test.ts` checks exact client values, NULLs, selections,
    identity reuse/change, large deltas, cumulative cap fallback, pressure and cancellation.
  - The receiver opens `browser/next-export.html`, which loads no unrelated conformance
    runner or released legacy engine. `MINNOW_EXPORT_GENERIC_PAGE=1` reproduces the historical
    page bootstrap; reports identify the bootstrap. This changes harness residency, not the
    production executor, receiver, transfers or credit policy. Compare absolute RSS across
    those scopes only with the bootstrap stated.
  - `MINNOW_EXPORT_PAGE_HEAP="$TMPDIR/export.heapsnapshot"` adds a page-side CDP
    heap snapshot after all frame delivery. It records pre/post snapshot heap, backing storage
    and renderer RSS. Snapshotting performs GC: use a separate diagnostic run, not its timings
    or post-GC snapshot as an export peak measurement. CDP `backingStorageSize` includes
    external strings as well as ArrayBuffers. Captures label it `backingStoragePeakMiB`; the
    historical `arrayBufferPeakMiB` key remains an alias, not a pure ArrayBuffer measurement.
  - `MINNOW_EXPORT_RSS_SERIES=1 npm run benchmark:export` keeps one worker, OPFS space,
    governor and page pool across five cold exports. RSS growth uses one fixed campaign baseline;
    each pass records page/worker heap and backing stores plus end-of-pass pool/cache charges.
    Without the diagnostic GC flag, collection runs only after the campaign, followed by space close and zero-charge checks. With
    `MINNOW_EXPORT_EXECUTOR_REFERENCE=REV`, five interleaved reference/current pairs share that
    actor; both source families load before the baseline. This paired scope includes both families.
    `MINNOW_EXPORT_DISCARD=1` is an explicit discard-consumer diagnostic: detach consumed column
    buffers, retaining dictionary deltas until stream close. It changes no public Result lifetime
    and does not guarantee lower RSS: backing-store disposal can still wait for GC/allocator work.
  - `MINNOW_EXPORT_RECYCLE=1 MINNOW_EXPORT_RSS_SERIES=1` is the dedicated executor/transport component bench for the adopted explicit return mode.
    The production owner client exposes it through `exportStream()`, separately from `query()`. It keeps the existing per-buffer frame contract. Its export
    receiver exposes `recyclingFrame(...).release()`: only explicit relinquishment transfers
    the dedicated frame buffers back. Receipt and cursor credits keep their existing timing and
    do not end ordinary result/view lifetimes. After release, typed views are detached (length
    zero, or `TypeError` on operations that require a live buffer); they must never be used again.
    JavaScript value arrays contain copied values and are not reusable native storage.
    The receiver copies dictionary deltas into compact stream storage before releasing a frame,
    so later dictionary codes never refer to detached buffers. Callers retaining views after credit
    hold client memory outside the worker result grant, as before; the pool does not bound arbitrary
    consumer retention. The benchmark discards each frame
    after counting it and explicitly releases it; normal buffered results and cursors do not.
    Worker returns use one-use slot capabilities tied to the originally sent dedicated buffer,
    its size and the detached sender wrapper. Unknown, duplicate, resized, detached and expired
    returns are refused. A cooperative receiver can only return the buffers captured by its
    handle; this is an internal protocol, not a physical-identity proof against a compromised
    receiver sending a same-sized replacement with a stolen capability. Pages, borrowed dictionaries,
    slabs and cached storage never receive capabilities. Only exact-size buffers are reused,
    cleared to fresh-allocation semantics, after the output grant reserves their charge.
    The return cache is capped at twice the 2 MiB credit window, including conservative entry
    metadata charges; capabilities are also limited to 4,096 slots. It evicts stale size classes
    and deletes empty ones. Refused/lost/late returns never delay execution or cancellation.
    Closing the stream's pool returns its charges; frames still held by a caller stay valid until
    that caller explicitly releases them. `scripts/output-return-bench.mts` records five
    interleaved CPU/wall component rounds. Five persistent-process Chromium A/B pairs are still
    required for throughput and fixed-baseline RSS. Five standalone recycling passes met the RSS
    bound; paired passes can inherit ordinary-result garbage from the previous variant. The return
    component increases CPU with disjoint ranges, and whole-export throughput does not improve
    beyond the spread. The lead accepted its memory/CPU tradeoff for explicit export; ordinary
    queries keep their batch target. Absolute Gate A throughput will be measured on a quiet host.
    `MINNOW_EXPORT_GC_EACH=1` adds post-pass forced-GC diagnostics, outside timed exports and
    outside the sampled peak. It is diagnostic evidence, not an RSS acceptance run.
  - `scripts/vector-materialize-bench.mts --compare=REV` isolates loaded-page vector building,
    including output allocation, sizing and decode, in five interleaved CPU/wall rounds.
    `--batch` compares 512/1024-row batches over equal rows; `--offsets --reused` isolates offset
    decoding without output allocation. Writing/loading, frame assembly and transport are excluded.
  - `scripts/result-sink-bench.mts --compare=REV --owned` isolates framing with fresh
    authorized source buffers and mixed numeric/dictionary columns. It charges source buffers
    before pushing and returns their charges on release. Input construction is excluded; decode
    and OPFS are measured by the whole export instead.
  - `scripts/executor-export-bench.mts` compares the real executor/result path with the historical
    adapter over the same memory-backed PageCache. `--compare=REV` instead freezes the whole
    executor dependency family at a Git revision and compares it with the current compiler.
    Physical groups have distinct addresses in both variants. Five interleaved fresh
    processes per variant exclude preparation, setup, warmup and GC and record process/thread
    CPU and wall time. This isolates worker export cost, not OPFS/renderer memory. Both use real
    in-process transfers; the adapter is not an alternative Gate A implementation.
  - `MINNOW_EXPORT_EXECUTOR_REFERENCE=REV npm run benchmark:export` runs five interleaved
    cold baseline/current production-executor pairs. The revision must exist locally; every core
    dependency is frozen, with no fallback to current sources. Both code families load before
    timing. Use standalone current runs for absolute RSS acceptance: the paired comparison
    also retains the reference code family.
  - The packed-frame copy-compaction experiment is **rejected**, with the production frame
    contract unchanged. `scripts/browser-perf/experiments/packed-frame-copy.patch` and its
    hashed base archive preserve the candidate without production imports. `MINNOW_EXPORT_PACKED_EXPERIMENT=1`
    requires the explicit export-bench opt-in; combine it with `MINNOW_EXPORT_RSS_SERIES=1`
    and `MINNOW_EXPORT_EXECUTOR_REFERENCE=095f5f1c` for five cold A/B rounds in one worker.
    `scripts/executor-export-bench.mts --compare=095f5f1c --packed` replays its CPU component.
    Every packed frame has one fresh buffer and aligned, bounded, disjoint views; both endpoints
    validate them, and retained UTF-8 dictionary deltas are copied into compact client storage.
    Generated diagnostics compare native bytes across layouts (including wide decimals, NaN words,
    NULLs, constants, dictionaries and >64 KiB values), reject malformed subviews, and check
    completion/abort/cancel charges. This is not an accepted frame format or a supported stored format.
    It adds a compaction copy after per-column decode: measured throughput regresses and RSS
    ranges overlap beyond the budget. Its doubled temporary-buffer reservation also refuses a
    previously supported 550 KiB row under a 1 MiB progress reserve. That failure is preserved
    as rejection evidence; it does not weaken the ordinary large-row properties. These results
    concern this copy-compaction implementation, not a proof that direct decode into packed output
    cannot work. The benchmark excludes SQL/catalog/root loading and client row-object assembly.
  - `owner-frames.ts` and `scan-export.ts` remain **historical scan-adapter diagnostics**, excluded
    from Gate A. Ownership/batch/IO/range/shape-transport/frame-copy experiment flags explicitly
    use `mode:"scan-adapter"`. No production module imports the old assembler.
  - The real `ResultChannel`, `frameByteLength` and owner transfer policy are reused. Frames
    go over a real `MessagePort`; the client checks sequence/dictionary/row/byte totals and
    returns cumulative credits at half the window or the owner's release delay. The timed
    export ends after all credits return. The client consumes typed frames, not JS row objects.
  - Table/group descriptors come from the fixture, replacing SQL lowering and B3 catalog/root
    loading. The historical scan-adapter/scan-core diagnostics request a 64 MiB row window
    through `TableScan.readWindowBytes` and
    the `chunkReads` factory: B2's shared `loadTogether` and one-pass pooled leases. This
    window is also the production default for a terminal, unfiltered full-table scan (including
    identity projections), with no runtime filter or locator consumer. Other plans retain cached
    reads; direct TableScan callers still opt in with `readWindowBytes`. Filtered/deleted groups
    retain selective reads. Resident shared loads preserve synchronous `next()` steps until a task yield is due. A refused
    optional window drops partial loads and shrinks before
    falling back to batch reads. Window planning, cached installation, sorting and read/page
    continuations use the same R23.5 task clock as the scan/driver through B1's `task.ts`
    extraction. Already-resolved storage promises do not restart it. Missing pages are claimed
    before a yield so concurrent loads share their completion; started siblings still drain on
    errors. Each scan owns a cancel signal, passed to its readers and storage. Abort skips
    closed readers' unstarted page jobs; already-started reads drain, and other live readers
    keep their jobs. Different cancel signals are never grouped into one shared read. Started
    rejections are observed immediately while preparation yields, then propagated after drain.
    `testing/scan-windows.test.ts` generates timers/cancel messages in multi-read
    windows, carried task budget and concurrent followers. `MINNOW_EXPORT_SCAN_IO_COMPARE=1` compares both policies over
    five interleaved cold rounds; `scripts/scan-io-bench.mts` isolates the real scan/cache over
    memory, with fresh caches, untimed warmup GC, and CPU/wall/read/charge measurements. Reported
    scan assembly/post/credit and inclusive `next()` timers can overlap; they are not exclusive
    phase shares. Raw scan statistics reveal dense/gather batches, splits and storage calls.
  - `MINNOW_EXPORT_SCAN_BATCH_COMPARE=1` measures 1/2/3 MiB decoded targets over five cold
    interleaved rounds, holding the row limit (2,048), borrowed outputs, read window and owner
    credits (4 MiB) fixed. This experiment also changes frame size because the labelled adapter
    owns one compact batch per frame. Actual frame/transfer counts, maximum frame bytes and
    outstanding credits are recorded. `scripts/scan-batch-bench.mts` isolates the same targets
    over memory with real query/result grants and in-process transfers (no MessagePort IPC).
    The core target stays 1 MiB: neither the isolated nor whole CPU medians beat their full
    spreads in the recorded investigation. A timed-out foreground campaign can resume an
    exact completed-case prefix; combine both logs and retain every completed pass.
  - Sparse CDP profiles (one-second sample interval) bracket setup-excluded worker CPU, not
    hotspots. Profile-count checks refuse missing brackets. CPU tick/notification latency
    remains. Both modes verify zero governor/cache/pool charge after worker close. A final
    client GC/RSS probe is after the campaign and never changes a recorded peak.
  - `MINNOW_EXPORT_SCAN_PROFILE=1` profiles only the scan mode, cold and warm, requesting
    500 µs samples. `scripts/scan-profile.mts` summarizes its `export-cpu-N` attachments:
    exclusive buckets and top self-time functions. CDP durations include descheduling and
    native read waits; active sample-count shares are hotspot estimates, not exact CPU seconds.
    Native reads, GC and idle/program samples remain separate. The worker's `/proc` CPU bracket
    still reports the actual thread CPU, excluding setup.
  - Varlen frame offsets use a typed ownership copy, with a subtraction pass only for biased
    offsets. `scripts/frame-copy-bench.mts` compares the full assembler against the parent generic
    mapping formula, five interleaved CPU/wall rounds over real decoded wide-column layouts.
    It compares complete frame digests and charges, without requiring a historical Git object.
    `MINNOW_EXPORT_FRAME_COPY_COMPARE=1` compares both formulas over real cold scan/transport,
    five interleaved rounds. Both own all borrowed buffers and use the same transfer policy.
  - Compact scan batches whose selected positions are contiguous use range APIs for sizing,
    value loading and decoding. Every position is checked; selections with gaps keep the gather
    path. Batch sizes, byte limits, borrowing, pushdown and output values are unchanged.
    `gatherBatches` still counts the compact-selection branch, including these contiguous spans.
    `scripts/scan-range-bench.mts` isolates this dispatch in five interleaved CPU/wall rounds over
    the real scan/cache/targets in memory. `MINNOW_EXPORT_SCAN_RANGE_COMPARE=1` compares the
    parent gather policy and range dispatch through whole cold scan/transport, keeping the
    adapter and owner transfer policy fixed. Neither comparison needs a historical Git object.
- The checksum-load CPU hypothesis from the export profile is reproducible with
  `npx vite-node scripts/hash-load-bench.mts`: five rotating rounds in fresh processes, CPU and
  wall medians/min/max, aligned and unaligned inputs, byte offsets, stripe tails, and consumed
  hash results checked across variants. The aligned unsigned/signed native-word candidates stay
  in this benchmark only: neither cleared the median-versus-spread rule. The engine keeps its
  explicit little-endian `DataView` reads. Cold IO/directory coordination and fixed-width decode
  remain the next profile-led candidates; window assembly is a smaller share of this workload.
- `scripts/scaled-width-bench.mts` screens separate dense scaled-float loops for u8/u16/u32
  deltas against the existing shared loop. It calls the full decode function, interleaves five
  fresh-process rounds, reports CPU and wall spreads, and compares every output byte (including
  raw NaN patches and signed zero). The prototype keeps division, never reciprocal multiplication.
  Its gain did not clear the spread consistently on patched pages, so it remains benchmark-only.
- What an export reads (`scripts/export-size.mts`, 262,144 rows of W1M): 1,055 B/row as flushed.
  High-cardinality text is 34% (`h02`'s free text alone 113 B/row), float64 31%, nullable
  floats 9%, int32 9%, decimals 8%; dictionary text 3%. Compaction gzip stores 869 B/row (−18%)
  but slows the decode stream from 224k to 65k rows/s from memory (inflate), so it does not pay
  for an export. Candidates, measured on the same values and page boundaries: float64 pages
  whose values are exact decimals stored as frame-of-reference integers, estimated −103 B/row
  (−10%), now the `scaledFloat` encoding: W1M stores 926.5 B/row (−12%), the OPFS table 998 MiB
  instead of 1,137; frame of reference bit-packed instead of u8/u16/u32 widths, −63 B/row
  (−6%), not adopted (its decode cost, under Pages above).
- First batch (`SELECT *` first page, and `ORDER BY` the primary key, the same rows): a scan opens
  each projected column's chunk (its directory only), loads just the pages the batch covers (with
  the dictionary for dictionary pages) and decodes those rows; nothing is done for the rest of the
  group. `scripts/first-batch-bench.mts`, 2,048 rows, warm with descriptors (load 15–27): W1M
  (200 columns) 4.2 ms, W500 (500 columns) 11.9–13.9 ms; cold (no byte or directory cache) 21–24
  ms and 62–79 ms, about half opening (directory read, checksum and parse), most of the rest page
  reads and their checksums. `varlenBytes` counts nothing for non-varlen pages and sums
  dictionary entry lengths in one loop per code width.
- Parsed pages ride on their space-cache entries (`ExtentReader.parsed` / `attach`): a reader
  attaches the page's descriptor (its `PageView`: views into the entry's own bytes, the validated
  structure) to the entry, charged in that entry at `PAGE_DESCRIPTOR_BYTES` (768; measured
  337–548 bytes, a fixed set of fields and at most eight views whatever the page's size), and
  dropped with it. Later readers reuse it when it was validated against the same directory fields
  (encoding, rows, nulls, large-value region, tag, scale, dictionary size), so a page is validated
  once per cache residency, not once per load. Views share the cached bytes, so nothing is
  counted twice. A chunk's dictionary rides on its dictionary page's entry the same way (the
  parsed dictionary, 306–413 bytes measured, charged at the same bound; each reader builds its own
  vector over it): 83 dictionaries of the W500 table load in 1.1–1.3 ms instead of 1.4–1.7. gzip
  pages are parsed per load: parsing inflated pages measured 1–11 % of a warm scan of a compacted
  text column (inflating, the larger cost, already happens once per residency, R15.5), so they
  get no descriptor. W1M, 0.1 % filter returning 30 columns, warm: 82.6 ms without descriptors, 52.9 ms with
  (load ≈ 16); W5M: 235 ms warm.

### Manifest (`format/manifest.ts`)

- The root is O(tables + ledger). Nothing is O(rows).
- Every reference names the extent it lives in (`BlobRef = {extent, offset, length, checksum}`,
  the storage track's shape), so reachability walks list extents without inferring them. Small
  blobs share 4 KiB-aligned extents; an extent is reclaimed as a unit. Page offsets are relative
  to their chunk's data blob.
- Every reference carries the checksum of what it names (a chunk's pages carry theirs).
- Space is reusable only when neither the current durable root, nor the previous one (the other
  root slot), nor any pinned root reaches it (two generations), and startup reads both roots'
  extent lists (ruling R25: `ManifestRoot.extentList`). The current manifest is format 3,
  with explicit run encoding; earlier unpublished development roots are refused.
- Startup order: acquire the fence → open the store session → open the extent space (read the
  current and previous roots' extent lists) → open the write path (a single log scan and replay, `publishedRows`
  staging included) → spill sweep → ready.
- Snapshot pins live in memory and are dropped when their client's lock is released.
- `walkReachable(root, reader)` streams every reference a root reaches (catalog, table
  statistics, group directory indexes and pages, staged transactions' directories and index runs,
  group roots, deletion bitmaps, row-id columns, chunk data, page directories, sketches, index
  entries, fences and Bloom filters) and the root's extent list pages; `reachableExtents()` is
  that walk as the extent space's `ReachableExtents` over the real codecs, the audit's
  cross-check. `listedRootExtents()` is what the space opens with: the root's extent list only,
  no group root. A failed metadata read rejects either.
- The write path keeps each root's extent list (`write/engine.ts`, an `ExtentListKeeper` built
  from the durable root at open): it prepares the list once a root's contents are fixed, encodes
  the root with it, and commits or aborts it with the publication. An injected `extentDeltas`
  sink is told the whole delta, list pages included. `ExtentDeltaResult.list` carries the
  prepared references; the engine owns the keeper, so observer sinks must return empty `list`
  and `pages` arrays.

### Manifest codecs (`format/manifest-codec.ts`, `blob-cache.ts`, `metadata-reader.ts`)

- Binary codecs (manifest version 2; envelope version 1) for the root (≤ 1 MiB), group roots, the paged group directory and each table's statistics blob (`TableStatistics`: per-column null counts, values, bytes and bounds over every group)
  (each blob ≤ 1 MiB). Each blob lists its extents once and gives every reference into one extent
  the same `ExtentRef`. Encoding is canonical (re-encoding a decoded value gives the same bytes).
- `TableRoot.groups` names a directory **index**; each index entry names a **page** of up to
  `GROUPS_PER_PAGE` (4,096) `GroupRef`s with its row-id range and counts. `writeGroupDirectory`
  keeps an unchanged prefix of full pages and descending power-of-two tail pages. Rewriting
  only the remaining canonical suffix encodes each appended group O(log GROUPS_PER_PAGE)
  times amortized, including variable batches; full pages stay shared on append. Mutations
  retain the unchanged canonical prefix. The index stays bounded across mixed histories.
  A table with no
  groups has a zero-length `groups` reference. The index has one 30-byte entry per page, so the
  per-flush index rewrite grows with the page count: full pages plus a logarithmic partial tail
  (a two-level index can replace it if that ever matters). The byte grammar and version remain
  unchanged: pages have always allowed any size from 1 through 4,096 groups. Physical packing
  does change the page/index bytes. Frozen baseline native files and a self-contained baseline
  build check successful continuation in both directions through every tail, boundary carry,
  shared-page edit, publication interruption/retry, corruption refusal and competing opens.
- Decoding is canonical: an extent table or type table with a duplicate, unused or out-of-order
  entry, a non-minimal integer, or ledger counts out of key order is refused, and a blob over its
  cap is refused before anything is charged. Strings keep a leading byte-order mark, and ledger
  counts decode into a null-prototype object (a `__proto__` key is an ordinary key).
- The walk checks each directory against what references it: index entries against their pages,
  pages against the table's `groupCount` and `liveRowCount` (staged directories: their
  `rowCount` and `firstRowId`), every row id against `nextRowId`, and each group against its group
  root's row count. A contradiction rejects the walk with `ManifestCorruptionError`.
- A cached chunk directory is checked against each chunk that opens it (its pages and dictionary
  must lie inside that chunk's data).
- Decoders never hash (the space or the root slot verified the bytes); they check structure and
  throw `ManifestCorruptionError`. Each charges `parseCharge(bytes)` to the caller's budget
  before it builds anything (`ParseBudgetError` on refusal) and returns the charge with the value.
- `BlobCache<T>` keeps decoded values across readers: pinned entries are charged to their holder,
  unpinned ones to the governor, which evicts them first. It backs the chunk-directory cache
  (`ChunkReadOptions.directories`, R15.7), the inflated-page cache (R15.5) and the
  `MetadataReader`'s group roots, pages and indexes, which are synchronous on a cache hit.

#### Shared immutable column directories

The write owner registers a parsed column-directory cache under the same governor as its other
metadata. `page/directory-cache.ts` keys entries by the complete immutable reference, including
the containing extent and checksum, and scopes the cache to that owner. Source sizing and scan
execution pass the same cache through reader options before wrapping page IO. A cache hit keeps
`ChunkReader.open`'s column-type and data-extent checks; a successful retaining parse can serve
later queries. The first read still validates the directory and its HLL body, and invalid bytes
are never recorded as an absent column.

Non-retaining sizing and export readers use once pins: they may borrow existing cached entries
without promoting them or admitting misses, including when coalesced windows are disabled or
refused. Cache bytes remain charged and evictable. Owner close
ends metadata-cache retention and unregisters it; a caller's pinned value stays charged to that
caller until release, and a late unpin drops the entry instead of recharging a closed owner.
Restore creates a new owner scope. Before parsing, the reader reserves descriptors plus
an encoded-length allowance for copied HLL and byte-statistic payloads, including malformed
inputs. After validation it releases the unused allowance and retains the exact copied-byte
charge with the descriptors. No stored encoding or result type changes.

`page/directory-cache.test.ts` checks metadata identities, bounds, refusal, once reads and close
lifetimes with generated checksummed fixtures. `testing/directory-cache-native.test.ts` checks
native repeated queries, changed roots, eviction, portable restore and a live lease at writer
close against independent PostgreSQL rows. These work-count laws use `seedsFor` and declared
reach; no elapsed-time assertion establishes cache correctness. The existing manifest suite
also generates refused and throwing holder budgets: a failed hit returns its cache pin and
preserves the original error before any caller credit is retained.

`scripts/directory-cache-cpu.mts` isolates native source sizing over flushed groups. It uses
independent processes, nine balanced CPU pairs and a preceding identical-build control, with
full row and sizing verification outside the clock. A component gain must beat the full paired
range and the control bias plus IQR. Whole-query acceptance remains a separate native run.

#### Reads that cost a transaction

On IndexedDB every platform read is a transaction, so the number of reads, not their bytes, is
what a cold query waits for. A store session that can read many ranges in one transaction offers
`readDataRanges`; the page cache then reads several slabs per request, and the space reports
`transactionalReads`. OPFS and memory stores offer neither and read as before.

- **Sizing reads only what the directory does not say.** `page/sizing-need.ts` names it per page:
  nothing for a plain page; the first word (its raw length) of a gzip page, which is never
  inflated; the values only when a single value's exact length is asked. The planner asks for that
  only when the bound from page lengths passes half of the room it has.
- **Read-ahead** (`page/read-ahead.ts`) gathers the directories and pages the caller is about to
  visit, up to 1 MiB in one read; each reader then loads, charges and releases its own pages from
  it. It is optional: its memory never waits, it halves its request after a refusal, and it holds
  what `admit` gave it until it is dropped. `page/columns-ahead.ts` runs it over a group's columns
  for sizing and for point lookups, on a grant of its own. A scan pays from its own grant, and
  `ScanMemory` drops the read-ahead before it refuses anything the scan needs, so a scan that fits
  without it fits with it.
- **An unfiltered scan reads on** for the rows its consumer still asks for (`rowsAhead`), so one-row
  steps under a small cap do not read a page per transaction.
- **Late fetch admits its winners' pages to the cache** there, one-pass or not: a repeated query
  otherwise pays for them again on every run.

`testing/cold-read-transactions.test.ts` counts IndexedDB transactions of cold and repeated queries;
`page/sizing-reads.test.ts` generates sources and checks what sizing reads and that its bound
holds; `exec/table-scan.test.ts` ("reading ahead changes neither the rows nor what fits") scans the
same table with and without it under generated budgets.

### Storage access (`access/`)

The single read/write contract (ruling R1): the write path implements it; the executor, lowering
and the owner import it directly.

- **One writer at a time.** `begin()` hands out the writer slot in FIFO order, so transactions never
  conflict. Readers never take it.
- **`commit()` is the irreversible boundary.** Before it the owner may cancel; once called, the
  transaction commits unless the write path fails. The write path records committed outcomes in the
  ledger (when durable under strict, when applied under relaxed); the owner records failures and
  settles no-effect requests.
- **Visibility is one comparison.** Every in-memory change has a `seq`: its commit LSN, or
  `PENDING_BASE + statement` while its transaction is open. A view sees `seq ≤ bound`. A read
  snapshot's bound is an LSN; a statement view sees earlier statements of its transaction, never
  its own.
- **Strict reads see only durable commits.** Nothing reaches a client before every commit its view
  observed, and every sequence block it drew from, is durable (`durable(lsn)`).
- **Sequences are not transactional.** Blocks (1 → 1,024 values, adaptive) are reserved by
  standalone sequence frames, so a value waits for one group flush, never for COMMIT. A crash skips
  the rest of a block. A standalone `SELECT nextval(…)` is at-least-once: a retry draws new values.
- **Scans are built on segments.** A snapshot lists each table's segments in locator order (groups,
  then memory), with sound page bounds (exact or null), deletion vectors for live rows, and
  dictionary codes kept. Groups are read through B1's verified cache with the format chunk readers. A
  memory chunk read that stops early (varlen output full or denied) resumes at `resumeRow(result)`.
- **Bounded memory reads use caller-owned outputs.** `MemorySegment.readHint` describes a common
  row/byte prefix and its publication-stable output, resident, scratch and I/O bounds. The optional
  bounded `chunk` step fills only prepared caller storage; a first null, wider integer or full arena
  returns a typed need before the affected row. Native int128 and stronger precharged `bigint[]`
  decimal destinations both work, including capacity-limited continuation. A caller choosing the
  stronger representation reserves its array pointers and BigInt slot capacity in addition to
  native lanes. B3 never replaces output buffers. Legacy calls without the step remain unbounded;
  B4 owns execution admission and consumer migration. The uncompressed 2,048-row/200-column
  metadata/input envelope is about 25.6 MiB including I/O, before outputs and downstream memory;
  it proves the bound once admitted, not admission at every smaller cap. Sizing retains no borrow,
  large values stream verified fragments into the prepared output, and snapshot release cancels
  reads while retaining the final pin until late I/O drains. Tests vary source and destination
  layouts, publication, row/byte continuation, multi-blob values and cancellation.
- **Point reads can keep their published readers.** ON CONFLICT DO UPDATE reads each conflicting
  row with one point fetcher per statement (`exec/point-fetch.ts`): the segment's bounded
  `readRow` (`readHint`, the caller's charged outputs, then `chunk` per column, under one routed
  read), not a one-row scan. The fetcher keeps its one-row outputs across rows (charged as the
  memo is), and the update takes the fetched row as its old version (`TableWriter.update`'s
  `PrefetchedRow`) instead of reading it again; it copies it only when the table has a referenced
  key, whose parent-key checks keep the new row's vectors until the statement ends. Its `ReaderMemo` (`access/reader-memo.ts`, passed as
  `MemoryReadContext.readers`) keeps the group root and column readers of the published memtable
  it last read, each reader with at most one page loaded (the one it read last), so consecutive
  rows of one page cost no load and rows of another page one load per column. An entry is reused
  only for the same segment and the same published root (full blob identity), so a publication or
  a re-staging between two reads opens new readers; the snapshot's pin keeps the old root's blobs
  readable through merges and flushes; the snapshot's release closes it, cancelling its I/O, and
  the snapshot's pins stay until a read in flight has drained. The memo is charged to the
  statement's grant (outside the pool's step room, so it never holds a progress loan open) and
  given back at statement end, on abort and on error; only the memo's own budget refusing memory
  declines it (the statement then reads on without it), and an optional probe it cannot fund is
  no refusal. Memo reads build no per-read composite signal: one per point read on the
  statement's long-lived signal made Node's dependent cleanup quadratic in rows. A memo read must
  use the memo's signal and cannot be a one-pass read.
- **Retention is bounded.** A reader borrows at most one chunk per memory segment. A frozen memtable
  stays resident (capped, writers wait past the cap) only until its flush publishes; then its
  readers are re-pointed to the published group under a pin taken during that publication, and
  the memtable is freed. Writers never wait on readers.
- **Large transactions commit through a staged root.** Rows past the memtable bounds are written as
  staged groups with staged index runs, published under the transaction's id, and committed by a
  `publishedRows` frame. Each staging rewrites the transaction's group directory whole; past
  4,096 staged groups it has several pages in one extent, and the next staging, the fold and a
  fold after replay release that extent once (R25).
- **Index runs are tiered.** A level of 8 sorted runs merges into one at the next level, so a
  point read probes at most 7 runs per level once merges catch up (7·L for L = 1 + ⌈log₈(N / M)⌉
  levels over N entries and M per flush), and at most 23 + 7·(L − 1) while they lag (writers wait
  at 24 level-0 runs). Each entry is written L times. A run is written in pieces when its block
  index or fences would pass one blob (a run's fences hold each block's first key, so a run of
  2 KiB keys fills them after about 1,000 entries): a merge's output, and a flush's, staging's or
  index build's run (`RunBuilder` `splitBytes`). The pieces are one sorted run (`RunRef.continues`),
  counted once toward the fan-in and the level-0 wait.
- **Indexes resolve by tombstones.** Entries are `(key, rowId, put | tombstone)` in layers, newest
  first. A delete tombstones every index, so a lookup never reads a deletion bitmap
  (`resolveVersions`).
- **The executor evaluates, the write path enforces.** Expressions, casts, defaults, generated
  columns, CHECK (through `TableRules`, which the executor's `compileTableRules` provides) and
  RETURNING (spooled until the owner acknowledges the commit) belong to the executor. NOT NULL,
  unique, foreign keys and their actions, and "row affected twice" belong to the write path. Unique
  and foreign keys are checked at `Statement.end()`; ON CONFLICT probes immediately. A write step
  records each unique key it gives a second live holder (a suspect, verified at statement end).
  An update skips that probe for the unique indexes none of whose key columns it assigns or
  regenerates (`TableWriterImpl.#sameKeys`): the new version keeps the key and the old one is
  tombstoned in the same step, so the key keeps its holders, and a duplicate the probe could
  find was recorded by the earlier step that created it.
- **Statements are atomic.** After any error the only call is `rollback()`, which undoes the
  statement.
- **`openWritePath` does the single log scan.** It scans, truncates and replays the log itself,
  after the extent space opens and before the spill sweep.
- **Storage goes through the extent space only.** No free map of its own; the log is reset only
  after the publish that covers it resolves; on an idle database with
  `waitingBytes > max(16 MiB, 5% of the data space)` it publishes one no-change root (ruling R10).
- **A failed flush or publish fails the write path.** Close and reopen; the ledger answers retries.

### Spill (`spill/`)

- The backend's scratch space (`StorageBackend.scratch`: the OPFS `spill` file, or IndexedDB's
  `spill` object store), fenced like the store, with space reused across queries through the
  storage free map. Only the in-memory backend uses the in-memory service.
- Logically emptied on open, never named by the root, catalog or log.
- No per-query caps.
- Write batching is charged to the operator's budget and is skipped when it refuses. The owner
  first admits the shared allocator's fixed 20 KiB workspace and sixteen metadata pages (84 KiB
  in all) through the constructor's `budget`. Metadata growth then pages to scratch without
  another operator allocation or a refusal.
- An operator writes in blocks. The partitions of one pass share one file and its 256 KiB batch
  (`SharedSpillFile`); `seal` gives the batch back once a side is written; a file refused a batch
  at creation takes one when the budget has room later. `testing/spill-cost.test.ts` bounds the
  scratch operations and bytes per input byte, `testing/spill-differential.test.ts` compares the
  answers with PostgreSQL.
- `scratch-spill.ts` keeps ownership and exact, coalesced free ranges in checksummed 4 KiB pages.
  Files hold scalar chain coordinates; no resident range vector or per-page batch map grows with
  append count. One cached page, two I/O frames, native-response credit and sixteen pooled release
  descriptors stay charged until accepted I/O settles. Closed metadata pages are recycled.
- OPFS opens one additional long-lived `spill-meta` handle. IndexedDB uses positive numeric keys
  in `meta`, separate from private extent-space pages and durable string keys. Startup sweep
  drains old files and discards both scratch namespaces. Neither is recovered or changes the
  supported database format. Terminal `close` refuses new files, drains accepted I/O and native
  releases, drops its frames and returns the workspace charge last.

### Memory (`memory/governor.ts`)

- One cap, which `usedBytes` never exceeds.
- Executions atomically admit their whole minimum: input parameters, bounded read-step and
  resident-page space, downstream buffers, private progress credit, and one result frame.
  FIFO admission waits while holding no partial reservation. A minimum above the whole cap
  raises `MemoryAdmissionError`. See [the bounded read-step contract](memory/README.md).
- Holder priority. New admissions (owners holding nothing) are served FIFO. Growth from an owner
  that holds credit it cannot release (`holdsCredit`: all writer growth, a native root's retained
  base, and the other holder sites the policy audit lists) is served before every queued new
  admission as soon as it fits, FIFO among holders, so a holder never waits behind a request only
  its own release could serve. Callouts (reclaim, eviction) that enqueue during a drain are
  re-checked before any grant. Holder priority changes order, never limits. Lifetime holdings (the
  native owner's scratch control) are registered as permanent: an admission needing more than the
  cap (or `cap - reserve`) less those holdings can never be served, so it gets 53200 at once rather
  than an endless wait, and queued requests are re-checked when a registration changes. An admission
  within that usable cap is served once the finite holder chains ahead of it finish. The writer's
  floors are revocable when idle, so they are not counted as permanent; what the write engine keeps
  until close, or for as long as the current state needs it, is (the page cache's fixed slabs,
  permanent storage, the current state's resident metadata and pin, its fixed controls and
  resident commit writers, and the change feed once created). A live-query runtime registers its
  base and feed listener until it closes. What a finite holder releases is not: state only older snapshots keep
  (a request it blocks waits for them), FTS mutation entries, pending index records. Unflushed
  memtable content (rows, index tombstones, deletions) is not permanent: reclaim on an idle writer
  flushes it, and publishes once when only a publication releases the rest. Every transition that can make the writer's
  forecasts retirable (a statement or transaction ending, a flush, merge or commit finishing) wakes
  queued admissions. `Governor.observeGrants` reports each grant synchronously with the queues at
  that moment, so suites check the serving order itself. The writer and a native root
  cannot wait on each other (one writer per governor; a native root queues its own step only after
  the writer's step has settled). Holder chains never wait on each other, and the governor checks
  it (policy point 6, the holder-chain invariant). `holdsCredit` names a registered
  `HolderChain`, never a bare flag. The write engine is the governor's one `"writer"` chain. A
  native root, the write index range cursor and an identity migration grow inside it (a root
  through its step boundary, the others through their transaction or statement view). Exclusive
  owner work (boot, reopen, snapshot import) uses short-lived `"owner"` chains. Holder growth that
  names no open chain of the governor, or that comes from an owner chain while the writer chain
  has a writing transaction open, raises `HolderChainInvariantError` (XX000) before it queues.
  A read snapshot's index range cursor never queues: a cursor cannot see its caller's grants, so
  its caller funds it atomically with its own admission. The ordered scan, admitted or not,
  opens its cursor on a grant of the query's complete admission, sized by what the cursor will
  read: `prepareResidentRange` for a wholly resident index (a small envelope), `planRange` when
  it can reach published runs. A bare `range()` cursor takes only credit granted at once and
  otherwise raises the same error before anything queues. Holder priority has no aging: a new
  admission waiting behind the writer's holder growth is served once the writer's holdings
  become reclaimable (its rows freed, its transaction ended), not merely when a statement ends
  (`testing/read-cursor-admission.test.ts`).
  The case this rules out: a foreign
  holder whose growth fits only once the writer's rows are released, queued ahead of the writer's
  commit, with neither able to move. Test: `testing/holder-chain-invariant.test.ts`. Readers are not holders: query preparation waits only while holding
  nothing (the preparation credit, below), since readers each retaining a source recipe while
  waiting could otherwise wait on each other. A statement never waits for what it could never get
  beside its own holdings (its grants, and the pins of every live view it made, `view`,
  `current()` and `readOwn()`, counted by identity, on every write step it waits in: its row
  growth too) and what its writer keeps while it holds the
  turn, with the queue ahead of it served FIFO: its fixed buffers
  and a preparation restart carry that bound (`servableNow`, `NativeGrantGroupOptions.holdings`)
  and are refused with 53200 above it, before they wait or when the writer's own work ends and
  its holdings are exact, and a restart waits for its measured need, never a doubled credit
  that is not admissible at once (memory/README.md). Policy: `holdsCredit`,
  `registerPermanent`, `servableNow` and `servable` in
  `memory/governor.ts`; tests: `memory/holder-priority.test.ts`,
  `memory/wait-policy-regressions.test.ts`, `memory/wait-wake-regressions.test.ts`,
  `memory/servable-beside.test.ts`, `testing/native-command-fifo.test.ts`,
  `testing/wide-insert-admission.test.ts`, `testing/servable-beside-writer.test.ts`,
  `testing/statement-wait-release.test.ts`. In test runs,
  `MINNOW_GOVERNOR_STALL_MS` turns any wait without governor progress into a `GovernorStallError`
  naming every holder, cache and lifetime holding. Progress includes any allocation, free or credit move on any grant, so a
  holder working inside memory it was already granted is not reported while it touches its
  grants; one computing longer than the window without touching any grant still is (a CPU-only
  false positive). Unrelated activity can hide a stalled waiter only until its hard deadline
  (6 windows): past it the waiter is reported whatever else moves, and the error says which rule
  fired.
- Query preparation never waits while it holds memory (`exec/preparation.ts`). Until the
  minimum is installed, every admission (retained source recipes, source sizing scratch,
  planning probes, parameter sizing) is one the governor serves at once, through the same call
  as without preparation, or (only when the attempt holds nothing) an ordinary wait. Otherwise
  the execution releases everything the attempt holds, waits holding nothing, and prepares again
  from scratch on a fresh runtime. That wait is the admission that would have waited, with its
  own label and named parts, plus a `query#N/preparation-credit` part; all of it becomes the
  next attempt's credit, a single pool: every grant the attempt obtains returns the bytes it
  releases there, so freed scratch serves the next phase. The request is twice the previous one
  when that is admissible at once, else the attempt's measured peak alone, at most the usable
  capacity (a peak need above it is `MemoryAdmissionError`, 53200). The wait carries what the
  statement keeps through it (its result grant, its writer's holdings:
  `NativeGrantGroupOptions.holdings`), so a credit that could never be served beside them is
  refused with 53200 rather than left waiting. Each credit is larger than the last and covers
  the stopped attempt's peak, so restarts are at most `ceil(log2(usable / first request)) + 1`
  that doubled plus at most one per admission of an attempt that took its measured peak.
- A grant _holds_ bytes, and its operator _allocates_ buffers out of them, so a non-spillable
  operator works inside its admitted minimum.
- Growth is charged before it happens, including the overlap while a buffer is copied.
- Aggregate input packing carries each proven parameter/column binding once through
  hash tables and spill rows, then restores logical key positions after aggregation.
  Identity casts and structurally identical CASE/COALESCE/NULLIF over those bindings
  can share storage; the original producer still evaluates every expression in order.
  Other computed values, typmod casts and GROUPING SETS retain their original layout.
  Restore steps over known byte/native scalar layouts with fixed-width transitions
  share one admitted peak: decoded input
  pages, output row, and one retained group key. Unused feed room is returned before
  merge/capture; per-helper limits do not replicate that peak. Wide pooled records
  use the existing value comparator, without a normalized byte-key sidecar. Variable
  transitions, parsed operands, and unknown widths retain their independent recipes.
- Aggregate progress follows each borrowing lane's complete physical row layout. The hash wrapper and
  fixed COUNT transitions do not reserve unused sort lanes. Conditional outputs use the largest
  reachable branch: COALESCE stops at a proven non-null constant, and its alternatives are never
  summed. Owned parameter bounds survive pressure checkpoints without rereading caller buffers.
  External transition/capture helpers share their sizing function with admission: their total
  pool peak is max(fixed minimum, 32 KiB + four times the largest value); the progress lane
  funds only its deficit above that fixed minimum. DISTINCT's value and
  ordinal sorts keep the merge-row recipe, using the same `sortMergeWorkspaceBytes` function
  as the runtime sorter. Slot assignment uses the same DISTINCT predicate
  as construction, so redundant TEXT MIN/MAX DISTINCT never shifts a later helper's credit.
  Restored byte extrema measure the decoded value they copy; encoded framing stays funded
  by the host I/O lane and is not counted as additional retained value.
  Spill staging reserves the complete row/page overlap even when an unsuccessful append has
  already grown some column buffers. The generated no-pressure campaign compares fitting plans'
  peaks with the pre-change admission policy, including caps just above the parent's peak.
- Reads by key size the rows they fetch. A key lookup's sizing probe names its selected locators,
  and a memtable source sizes those rows from their own widths (`ReadSource.locators`), not from
  its chunks' maxima; a stored group reads only those rows' pages and values. A small row beside
  a wide one is not sized as the wide one. Execution matches that: the memory scan reads a chunk only from
  its first live row to its last (`exec/memory-scan.ts`), so a selected row is decoded alone, not
  after its chunk's earlier rows. Its read bound
  then covers the complete read step of any row it fetches (`ReadBound.stepCovered`), so that
  source's own progress lane funds nothing again; the four-copy envelope keeps its meaning for
  every other operator. Plain delivery whose columns have bounded input widths funds the
  emitted row's own copy once its minimum is over the cap (the aggregate result recipe),
  instead of the source's read envelope a second time; modifications keep their envelope.
  `testing/wide-row-read-need.test.ts` holds key reads beside and of wide rows to an
  independently derived need. When a key read's selected rows lie in one memtable chunk, sizing
  retains that chunk up front (`QueryRuntime.retainSourceRow`, `prepareRead({ locator })`): the
  read sizes and executes over the retained chunk, and funds no publication it would not read
  (`MEMORY_READ_RESIDENT_BYTES`). A publication meanwhile lends the chunk's columns, charged to
  the write owner, until the query ends (`testing/retained-key-read.test.ts`). Only the table's one
  source retains this way: a second source of the table (UNION ALL, a self-join) may read another
  memtable and keeps the whole-table retry. A stored key's locator, or one in a memtable already
  published to a stored group, retains nothing and builds no segment wrapper
  (`TableSnapshot.readRecipeBytes`, answered from the group directory and the memtable's
  publication). A recipe builds no wrapper list of its own: it reads through the view's
  wrappers, which the view builds one at a time as they are read (`TableSnapshotImpl.segmentAt`)
  and, once a reader is past `SPARSE_SEGMENTS` of them, as its one list (`buildSegments`, keeping
  those already built), never a second index of every wrapper
  (`testing/scan-segment-map.test.ts`). A key read's sizing visits only the segments its source
  lists (`page/read-bounds.ts` `boundSource`), so it builds no wrapper for the others
  (`testing/retained-key-read-lifetime.test.ts`). A retained read takes the emitted-row result
  sizing, as an over-cap read does.
  `testing/retained-key-read-generated.test.ts` generates key count, key spread (one chunk, two
  chunks, a chunk boundary, stored, missing), one source or several, and a publication between
  sizing and execution (`RETAINED_KEY_READ_REACH`).
  A table of one segment (`TableSnapshot.segmentCount`, counted without building the list) is
  retained whole, as the over-cap retry does, its grant charged what the installed recipe keeps:
  the table's price (`TableSnapshot.wholeRecipeBytes`: the memtable's physical columns, or a
  published memtable's replacement group reader) and the runtime's bookkeeping of it
  (`RECIPE_INSTALL_BYTES`, and `RECIPE_RUNTIME_BYTES` for a runtime's first recipe), measured
  against the live grant by `testing/whole-recipe-bytes.test.ts`. Up-front retention
  (`retainSourceRow`) is opportunistic: a read retains only when the grant is there at once
  (`tryAdmit`), never waits for it, and otherwise takes the path sizing without it takes. The
  over-cap retry's whole recipe (`retryResidentSources`) is the read's own need: when its grant is
  not there at once it is admitted through the preparation facade, which waits holding nothing,
  carrying what the statement keeps (`besides`), as main's retry waits for its tail recipes. A
  recipe goes at the phase change after the producer that read it
  (`testing/retained-recipe-phase.test.ts`). `testing/retained-key-admission.test.ts` generates
  table shapes, widths, an unselected wide row in the key's chunk, and queries (keys, spread keys,
  aggregates), bisects the smallest fitting cap with and without up-front retention
  (`QueryRuntime.retainUpFront`), checks that every larger cap fits, and leaves free credit at
  retention's boundaries beside the read's writer's or another statement's holding: the read is
  served wherever sizing without retention serves it and never waits where that does not. Its
  staggered dimension starts six copies of the read 0 or 1 ms apart on one governor, just above
  the smallest cap that fits one: they take turns and each is served
  (`RETAINED_KEY_ADMISSION_REACH`). A preparation admission that waits holding nothing carries
  what its statement keeps (`PreparationGovernor.besides`), so it is refused rather than left
  waiting on its own writer. A snapshot keeps the memory segments that borrow a chunk
  (`SnapshotImpl.noteBorrow`, dropped when the borrow ends), not every table view it hands out, and
  ends their borrows at its release, a recipe's own segments included; the views a query opens to
  choose a retention use one module-level deny budget, so a transaction keeps no finished query.
  The recipe's segment facade returns the generic `Array.prototype` methods, so a caller's
  methods, iteration and spread read each index through the caller's own facade.
- Caches are evicted before anything spills. Several may register (the space's page cache, the
  decoded directory and metadata caches, the inflated-page cache); eviction takes the entry unused
  longest across all of them (`oldestUnusedAt`). An unregistered cache leaves the governor's
  table once it holds nothing (a query's root cache stayed there, with the query's preparation
  governor, for the governor's life).
- Progress loans are scheduled before admissions and may use the reserve: a queued admission,
  growth or the cache never delays a loan, and a loan waits only for earlier loans to be repaid.
  Progress follows if each loan covers one bounded step. A loan belongs to its grant from the
  moment it is served, so a close at any point returns it; `repay` validates before it changes
  anything.
- The drain is not reentrant, a closed grant is inert, and abort listeners are removed.
- Loan-backed bytes leave a grant only through `repay`; `release` returns only holdings beyond the
  outstanding loan (`LoanBackedReleaseError` otherwise).
- `tryAdmit` admits synchronously when the minimum fits and nothing is queued (the point-read fast
  path); it never jumps a queue and otherwise returns null.
- Isolated legacy operator grants still use the shared reserve and its `ValueTooLargeError`.
  Compiled executions use their own admitted progress credit instead of waiting on another
  execution's pinned or minimum memory.

### Pipeline (`exec/pipeline.ts`)

- Kernels are synchronous.
- `push` returns `ready` or `blocked`, and a blocked batch stays borrowed until `ready()`.
  Operators resume partly consumed batches themselves.
- `next()` and `finish()` return a value when nothing waits and a Promise only when they must
  wait; the driver awaits only real Promises, and `drive` returns no Promise when the whole
  pipeline finished synchronously.
- After `YIELD_INTERVAL_MS` (4 ms) of synchronous work the driver yields a task (`setImmediate`
  or a `MessageChannel` message, never a resolved Promise) at the next batch boundary. In a
  browser or worker, a yield is a `setTimeout(…, 0)` timer turn once `TIMER_TURN_MS` (50 ms) has
  passed without one, because a user agent may run message tasks ahead of timers indefinitely.
  So a timer due during a long query (owner liveness, idle flush, transaction timeouts) runs
  within about 50 ms plus a slice of becoming due: an extra scheduling-latency budget, not a
  deadline, so a timer that must finish its work by a deadline has to be armed that much
  earlier. Operators pace their own output the same way: a slice ends only at a task yield, not
  when downstream backpressure resolves at once. `pipeline-yield.test.ts` checks the yield on an
  event loop that always runs messages first, and `browser-tests/next-yield.spec.ts` in real
  Chromium, Firefox and WebKit (where message-only yields serviced no timer at all). On Node a
  yield is two chained `setImmediate`s: an immediate queued from a message or timer callback runs
  before the timers and messages that came due meanwhile, so the second makes the work resume only
  after a full loop turn.
- `abort` releases grants, spill files and transferred batches.
- The driver adds no cancellation machinery without a signal, and with one each wait removes its
  listener, so a long stream retains nothing per batch.
- Work that recurs within a statement (a read, a lease, a growth wait) never makes an
  `AbortSignal.any` of a long-lived signal. Node links each composite to its sources and drops it
  through a FinalizationRegistry callback that walks all of a source's dependants per collected one,
  as a task of its own: a spilling GROUP BY under a 24 MiB cap made 400,000 of them, and a trigger
  UPDATE of 8,000 rows made 336,000 (native steps, root funding, row bindings, checks and follows).
  How long that cleanup blocks depends on the platform and the Node version: tasks of 2-6 s on the
  Mac first measured, seconds on Linux with Node 22, little on Linux with Node 24 and 26 (the
  changelog gives the measured figures). Two forms replace it (`signals.ts`):
  - `sharedSignal`, the follower of a native composite (below), made once per distinct tuple of
    sources and reused while they live, for sources that outlive the work (a statement's, an owner's): a credit growth, a
    statement's memory waits, a retirement cursor's window refills, and a transaction's signal
    with its calls' (in a cache of the transaction's own, `sharedSignalCache`, so its pairs go
    with it). It aborts with the first aborted source's reason and puts no listener on the
    sources.
  - `linkSignals`, for a tuple with a source made per call or per row (a page read's step and
    caller signals in `exec/read-step.ts`, a native step's own request, a trigger row's command
    root, a scoped sort grant): a controller with one listener
    per source, released on every exit path (`withLinkedSignal` for a synchronous throw too). A
    listener can be kept from running (an earlier listener of the source stops the event), so the
    work checks the sources themselves (`check()`) after each wait and before it returns, and
    takes the reason of the first aborted source in order. A memo entry and a memory read forward
    the caller's signal into a controller they own the same way (`write/memory-read.ts`).
  - No engine listener goes on a signal that code outside the engine also listens on, since that
    code can stop the abort event's propagation (#84 round 2 review: a read then waited for its
    I/O, an admission for an unrelated holder, and a cancelled preparation committed). A caller's
    signal is followed by one engine-owned signal (`ownedSignal`, made once per signal, so once
    per statement), and every listener goes on that, the client's included (`owner/client-call.ts`,
    `owner/client.ts`: an unsent request is checked again before it is sent); signals the engine
    makes are owned already (`ownedController`). Provider signals (a lock's or a lease's loss)
    are the providers' own and keep their listeners.
  - No engine listener goes on a native composite (`AbortSignal.any`) either. Node keeps a
    composite that has an abort listener alive, in a module-level set, while its sources may
    still abort; a listener whose closure reaches a source (a lease holds its lock, whose loss
    signal is the source; a client holds a request, which holds the caller's signal) then keeps
    itself, the source and everything it reaches alive for good once its holder is abandoned (#84
    round 8 review, P1: simulated leases abandoned at power loss grew `crash-sweep-native` to
    3.16 GB). `ownedSignal` and `sharedSignal` return a plain owned follower of the composite
    (`Follower` in `signals.ts`), which the composite's one listener aborts through a `WeakRef`.
    So a follower lives only while the signals it follows, or the follower itself, are
    reachable: a site that listens on it keeps one of them for as long as its listener must run
    (`testing/cancel-after-gc.test.ts`). A FinalizationRegistry removes that listener once the
    follower is collected; it reaches the
    composite only weakly too, since it keeps what it holds until then, and an aborted
    composite's reason may reach the follower (a write path's `WritePathClosedError` reaches the
    path, its lease and the follower of its own signal: closed databases stayed for good).
    `testing/lock-loss-lifetime.test.ts` and `testing/unsent-request-cancel.test.ts` check that
    abandoned holders and clients, and followers whose reasons reach their sources, are
    collected.
  - An owned signal is never handed to code outside the engine: owned marks who may listen, not
    who may receive it (#84 round 3 review: a page reader stopped its read's owned signal and
    borrowed through a scoped grant with it, which then never woke). Each consumer (a page read, a
    reader's I/O) gets `ioLink`: an ordinary controller of its own, forwarded by one engine
    listener and released when the consumer is done, so one consumer cannot stop another's
    cancellation either. Handed back to the engine, it is followed through the owned signal it came
    from, with no composite: a published memory read's per-read target meets a read step's signal
    in `linkSignals`, not in a native tuple.
  - Waits that resume check their sources before they commit anything: root funding's zero-growth
    return, a native root's opening after its admission, a registry command after each reload, a
    read step before its fallback read. A read cancelled while its reader fails ends with the
    cancellation's reason, and a snapshot or memo closed by the caller's own listener keeps it.
    `testing/stopped-caller-signals.test.ts`, `testing/stopped-caller-gates.test.ts` (generated
    over seventeen owner gates and the signal's lifetime) and
    `testing/published-read-signals.test.ts` (generated over a published read's reader and the
    caller's listeners) pin it.

  `testing/abort-signal-reads.test.ts` counts composites per statement (a spilling GROUP BY,
  writes over an index, a trigger UPDATE and parent key updates through the native owner) and the
  longest task of that GROUP BY; `testing/signal-links.test.ts` pins a page read's cancellation
  under a stopped or nested abort, the listeners left on error paths, and the composites of
  recurring waits, admissions and refills; `testing/memory-read-memo-signals.test.ts` a memo that
  reopens per read.

- Each edge holds at most one in-flight batch, plus whatever credits the producer has handed out
  as transfers.

### Executor entry point (`exec/executor.ts`, `result.ts`, `scan.ts`, `memory-scan.ts`, `rules.ts`)

`createExecutor()` (`exec/create.ts`) now implements the query entry point. It prepares immutable
recipes for VALUES, table scans with pushdown, filter/project kernels, hash aggregation and
DISTINCT (including empty tuples: zero rows over empty input, one otherwise), hash joins (including keyless joins), sort/top-N, windows, and LIMIT/OFFSET. Each run
owns its kernels, grants and source borrows. Preparation checks immutable operator metadata,
without admitting execution grants or building breaker pools. A bound zero LIMIT skips its
input in both reservation and execution, including a zero stored on an ORDER BY sort.
The active node first binds both bounds and validates OFFSET before LIMIT, once per execution;
zero does not suppress its own negative/overflow error. Bounds in an unopened child stay
unreached, and prepare-time capability checks still cover that input. Streaming LIMIT/OFFSET passes its remaining
row demand through projections and nested limits to TableScan. The scan bounds payload decoding
and output, retains the unconsumed suffix of a borrowed memory chunk, and applies sparse
predicates and deletions in vectorized ranges before bounding survivors. Separate filters and
breakers stop demand propagation. `scripts/next-executor-bench.mts --component scan-limit`
measures this scan/operator pair in interleaved Node CPU rounds over the real stored fixture.
Ordinary sorts and top-N retain one physical slot for proven direct-column aliases,
including aliases restored by aggregate packing through nested projections. They
remap their keys and restore every logical output afterward. Different source
columns and computed expressions keep separate slots. At the result boundary,
each logical alias owns independent mutable buffers, including after transfer.
Complete execution admission funds those copies; repeated variable scan bindings
use an additional publication-stable one-row sizing pass, with no producer or
execution reservation held while it waits. Tiny aliases do not multiply the
four-MiB progress floor. A detachable source buffer is adopted at most once;
other aliases copy. Client release pacing counts each backing allocation once.

Wide top-N queries can sort keys and row locators, then read the surviving payload columns
through TableScan in physical order. A charged, spillable ordinal sort restores SQL order.
The initial shape is an identity projection over an unfiltered scan with at least 16 columns,
one to four direct fixed numeric/temporal keys, and a constant LIMIT from 1 through BATCH_ROWS,
in a parameter-free plan without WITH TIES. Its fetch reserves memory-segment staging as well
as read/sort buffers. When the additional fixed minimums cannot fit, preparation retains the
ordinary recipe for execution under that cap. The query's pin protects locators through
publication and payload reads. Internal helper grants report statistics through the original
IR operator, including the peak sum of simultaneous holdings. Winner payload reads are
one-pass, except where a read costs a transaction: existing cache hits remain usable, while new encoded pages, parsed directories and
inflated pages stay private to the reader. Sparse payload leases use exact-sized buffers rather
than rounding each column's small page up to a pooled buffer. Selection still decodes only
sort-key columns; fetching visits winners in physical page order before restoring SQL order.
`scripts/next-executor-bench.mts --only sort_topn_wide --whole-compare late-sort --component late-sort`
compares both strategies in interleaved Node CPU rounds over the same committed fixture.
The whole-query comparison includes SQL/lowering/prepare/materialized rows; the component
times the prepared scan/sort/fetch/frame pipeline. `--whole-compare late-fetch --component late-fetch`
compares cached and one-pass winner reads and also isolates LateFetchOperator plus ordinal
restoration, with selection and result frames outside that component's timed samples.
These are Node measurements.
For aggregation, `--only agg_highcard_int,agg_3dims_20aggs,agg_count_distinct --component aggregation`
rotates five or more CPU rounds over the stored scan/project feed, aggregation over an exact
cloned input fixture, and the prepared full pipeline with owned result frames. The report
records the referenced scan columns, forms of input vectors, batch sizes and frame counts.
Input copying is outside the timed samples. The three costs are diagnostic rather than
additive: their sinks, downstream sorting and cache/GC interactions differ. This Node adapter
calls the executor directly; it does not measure owner worker transport.
`--component aggregation-light` adds workload-specialized plain-TS/open-addressing baselines
on the same decoded million-row inputs. It matches downstream sort/top-100 work in the operator
comparison, checks every result, and rotates at least five CPU rounds with the prepared whole
pipeline. The ordinary whole-query samples still include SQL/lowering/preparation separately.
The wide shape compares a raw-byte fused loop, raw-byte grouping plus full-column loops, and a
dictionary-native variant whose entry hashing, global mapping, row translation and ranking are
timed. Numeric widening to Float64 is fixture setup; the operator keeps native input forms.
A scan/project/discard feed measurement helps interpret the whole-query gap (the sinks are not
additive). Its packed five-AVG state retains every independent Sx/Sxx transition; only counts for
certified identical non-NULL row sets coincide. Integer sums use the written row-count/range
bound in the source. Allocation and final ordering are timed; input flattening is not.
These are optimistic fixed-workload observations, not mathematical lower bounds or proof of a
JavaScript limit. They borrow immutable inputs and omit governor, spill, cancellation and task
pacing. Presizing assumes the catalogue's domain bounds, and the original operator retains its
dictionary representation. Highcard `native` certifies the actual min/max domain inside timing,
then uses direct-address packed COUNT/SUM state; a domain wider than 2^22 values keeps the exact
hash fallback. `split` aliases its hash baseline, and DISTINCT aliases both plain variants.
`scripts/next-highcard-domain-bench.mts --rows 1000000 --repeats 9` isolates these highcard
algorithms against the existing matched operator without writing or scanning a table. The probe,
state allocation and top-100 selection are timed. This is a benchmark kernel, not an executor
plan; it borrows immutable non-NULL int32/finite float8 inputs under the source
cardinality/magnitude bound. Generated PGlite checks cover negative and endpoint domains, holes,
wide-domain fallback, signed zero and exact count-desc/key-asc ordering.
The same component script's `--candidate` flag measures the charged
`DomainCountSumOperator`: complete decoded min/max probing, optional packed state, an exact
disjoint hash fallback, top-N group-id selection and copying only the winners. The default
executor selects this operator for one int32 grouping key, COUNT(*) and SUM(float8), with
count-desc/key-asc bounded top-N, only when the pinned snapshot's complete stored-column
statistics certify exact finite integer bounds and a safe row count. Nonempty memory segments,
unknown bounds, computed keys and filtered sources retain ordinary aggregation. Deleted
physical keys may widen the certificate, never exclude a visible key. Every key remains
range-checked; a wide domain or unavailable optional credit keeps the exact general fallback.
The read-sizing pass folds existing group-root statistics without another source scan.
Winner buffers are admitted up front, optional table memory is released before downstream
output, and `createExecutor({ domainCountSum: false })` retains the ordinary hash plan.
The direct-address kernel itself does not spill; the executor now chooses the bounded external
aggregation recipe when no complete direct/hash workspace is certified. The paired million-row Node component passed
with a −55.578 ms median delta against a 32.005 ms IQR (9/9 favourable;
full delta range width 51.571 ms);
the stored whole query passed reverse-test non-regression (−27.729 ms median,
159.009 ms IQR, 388.594 ms full range width, 8/9 favourable).
No statistically accepted whole-query gain is claimed. The committed raw pairs are in
`scripts/bench-evidence/aggregation-paired-2026-11-08.json`.
For the wide and highcard component drivers, `--paired --repeats 9 --warmups 10`
times only adjacent control/candidate runs, alternating AB/BA on the same decoded fixture.
`next-executor-bench.mts --paired --repeats 9 --whole-compare wide-typed` uses the same
pairing for stored queries. Reports retain every CPU sample and candidate-minus-control
delta. A component gain requires its negative median delta to exceed the paired delta
IQR and at least seven of nine pairs to favour the candidate. Quartiles use linear
interpolation at `(n−1)×p`; reports retain Q1, Q3, IQR and the full minimum/maximum
range. No-regression is the same test in reverse: a positive median greater than IQR
with at least seven of nine pairs favouring control is an accepted regression. Output comparison and
profiles are outside the component timing; query materialization remains in whole timing.
The report includes CPU samples, full spreads, checkpointed partial rounds, profiles and the
actual transformed JS needed to interpret line-level ticks. No baseline is an executor path.
Native `keyLookup` and `indexRange` inputs execute without a diagnostic option, at query
roots and beneath filters, projections, joins, sorts, LIMIT and modification inputs.
The whole query funds separate cursor/key and selected-row fetch workspaces before either
opens. IN lists materialize one key at a time: up to sixteen complete query keys use bounded
encoded-key duplicate checks; larger complete query lists mark the rows they read in a charged
bitmap, which grows in memory while there is room (up to a sixteenth of the cap) and then uses one
spill file (`exec/modify-target-set.ts`). The rows of many keys gather into batches, so each page is
decoded once. The planner has no count of distinct values, so execution decides between the index and
a scan (`readPlans` in `exec/index-access.ts`), for one value, a range, `IN` and `= ANY(array)` alike:
a list longer than one key per 150 rows is scanned for at once; otherwise, when 2,048 rows are found
before any was read, the other entries are only counted, and past one row in 100 a scan tests the
condition instead (`lookupLimits`, `ir/costs.ts`, which the planner asks too). A scan reads the key
column, which the lookup itself may not output: its plan says so (`scanOnly`). It also needs more memory: with little room the read stays on the index.
Partial probes and multi-key modifications sort and deduplicate locators with spill,
retaining physical target order for writes. Serial join, aggregation and binary EXCEPT inputs reuse
one prepaid cursor workspace after the preceding cursor has closed and repaid its loan; recursive,
buffering-window and volatile plans retain independent workspaces. An aggregation phase never reads
its input again, so a phase change opens the shared workspace anew for the lookups still to come,
and drops it when none is left. Deterministic key casts
are validated before the first probe, so LIMIT cannot hide an invalid later IN-list key. NULL keys never match; key casts must
produce the indexed physical type, while widening comparisons retain a scan. Cursor and
fetch inputs use the same pinned snapshot through staging, publication and concurrent writes.
A satisfied streaming LIMIT stops fetching and evaluating later rows. SQL ordering still
requires ORDER BY. Existing TEXT-to-integer cast-kernel refusals are independent of access
path selection; integer inputs accept supported explicit numeric casts. Composite-prefix
queries retain scans unless every indexed column is proven non-null by its schema or a
strict predicate: native indexes omit tuples containing any NULL component.

The selected-row fetch is sized over only the groups the lookup's keys name. Before admission,
sizing binds the parameters and encodes the same keys on its own scratch grant
(`index-lookup/sizing`: twice the key minimum plus 8 bytes per locator), probes the same pinned
view, and charges the distinct segment list (`index-lookup/segments`, 4 bytes per locator). The
scratch is released before sizing continues. The list stays held through every sizing of that
source in the pass (its read bound, and the per-column widths of sort and join keys, bounded
columns, JSON keys and result columns), so none of them sizes the whole table. The list and those
sizings are preparation admissions (see Memory): one that would wait while the list is held
releases the whole attempt, which prepares again with a credit covering both, so sizing never
waits holding the list. More
than 2048 locators, a scratch the cap cannot hold, or keys that fail to bind or encode all size
the whole source: execution raises any key error in its usual order, and nothing is refused below
the cap. A sized lookup opens a sizing cursor per probed key before its execution cursors (per
preparation attempt: a restart closes them and probes again); each closes at once on
cancellation and settles before its memory is released. A trigger body's input query runs on
prepaid shares that may not admit while one is held, so its lookups size the whole source.
Primary-key window sizing never reaches a body, whose input has a modify root.
Ordinary SQL selects the admitted index recipe for a direct, complete
primary-key ORDER BY with LIMIT or OFFSET, including OFFSET without LIMIT. The pinned
catalog must certify the same unique key columns, byte collation and direction. Direct
projections are supported; row-locking intent, filters, computed ordering, partial keys, mixed
directions and readers without `planRange` retain the generic scan/sort recipe. This exclusion
does not add row locks; the SQL guide documents the current locking semantics.

The executor atomically reserves the execution cursor's minimum with payload reads, locator
buffers, ordinal restoration, parameters and result delivery. The execution cursor opens once
with its dedicated grant; a cursor never self-admits. LIMIT and OFFSET are both validated
before opening, including LIMIT zero. OFFSET uses the visibility-safe cursor `skip` operation;
only surviving locators reach payload fetch. Close drains pending skip/next before releasing
the cursor grant. If the optional recipe's complete minimum cannot fit, execution retains the
generic plan before opening any producer.

Payload sizing reads only what the fetch can reach. When LIMIT is at most one cursor batch
(2048 rows), sizing first reads the window: a second, single-use plan on the same pinned view,
opened with its own scratch grant (`key-order/window-sizing`: the plan minimum plus 8 bytes per
locator, charged before allocation), skips OFFSET and reads up to LIMIT locators. That cursor
closes at once on cancellation; its scratch is released only after its pending index call
settles, and always before execution is admitted. The same admission charges the window's
distinct segment list (`key-order/window-segments`, 4 bytes a locator, sorted in place). Only
the groups those locators name are then sized. The list, the window scratch and that sizing are
preparation admissions (see Memory): if one would wait while the list is held, the query releases
the whole attempt, including the list, and prepares again with a credit that covers them
together, so it never waits holding the list. The execution cursor reads the same window from the
same snapshot, so every group it fetches was sized. Without a preparation restart, such a query
opens exactly two cursors (sizing, then execution), each closed and each reading at most
LIMIT + OFFSET rows; each restart closes its attempt's sizing cursor and opens one more.
Larger or unbounded windows, LIMIT 1 over a resident one-chunk table (its single-use resident
range), and caps the cursor path does not fit open one cursor or none, and size every reachable
source with conservative metadata, including publication-safe memory read hints.

Payload fetches run in physical page order. Monotonic batches stream directly; otherwise a
charged, spillable ordinal sort restores the surviving rows' key order. This does not sort
the complete input. Explicit diagnostic IR and legacy readers remain outside this admitted
SQL recipe. `scripts/next-executor-quiet.mts` compares complete frozen parent/candidate cores,
with nine adjacent AB/BA pairs, full untimed output checks and R type 7 paired IQR judgement.
Its `--check` mode uses seven rows and requests no CPU samples. Actual timing requires the
quiet-host runner; no first-page target is claimed from loaded-host correctness runs.
The optional index recipe includes integer parameter bytes when checking its fixed minimum;
other input kinds retain the generic recipe. Zero still admits and binds all inputs through
the normal reservation path, with no operator entries or opened input.
Small compiler probes determine
kernel buffer minimums; the generated allocation matrix checks them against real batch-sized
buffers. Execute accepts caller-owned parameter values (keep them unchanged until execution ends).
It admits the encoded inputs and active operator minimums atomically, then binds using that
execution grant. UTF-8 buffers, mutable byte copies and numeric conversion scratch are charged
before allocation and released on execution completion, cancellation or error. Immutable BigInt
coefficients can be adopted. An input whose complete execution minimum exceeds the whole cap raises the governor's
`MemoryAdmissionError`; parameter inputs do not spill. Explicit `bind(values, grant)` callers
must keep that grant alive for the bound vectors' lifetime. Computed join/sort/window arguments are projected
into hidden columns and removed from visible results. No runtime code generation is used.

The owner composition uses it by default; protocol tests over `StandinWritePath` explicitly keep
their synthetic executor. Native INSERT VALUES/SELECT, UPDATE, DELETE, ON CONFLICT and RETURNING
execute with statement snapshot input spools. When the input runs in producer phases (text
concatenation, spilling aggregates), the input spool holds no rows at a phase handoff (rows reach
the modification root only after the last cut) and releases its buffers there, since they share
the result reservation the handoff parks; each phase builds its own spool. RETURNING and ON
CONFLICT also bind a writer, row rules and their own grant with each phase's graph: these close
at the handoff, holding no row yet, and the next phase binds them again. Joined/index inputs retain locator identity;
repeat tracking and returned rows use charged, spillable state. SQL writers without a unique-target
proof require the admitted tracker before writer lookup, including raw executor requests. The
direct-native legacy target Set cannot be selected by SQL. Complete-row validation includes
closed text sets as well as NOT NULL and CHECK, including precise generated-error replay.
A terminal source SQL value error stays after its sealed candidate prefix: earlier rows run
through their row rules and RETURNING before that error is raised. A failed batch preparation
replays complete candidates in order, so a later row's CHECK cannot hide an earlier RETURNING
error. NEW+RETURNING also binds this shared validator for column restrictions on tables
without CHECK/generated expressions; raw executor callers must supply the admitted scope.
The explicit column-only binding refuses tables whose lowered expression rules are needed.
Cancellation, admission, unsupported plans and storage faults fail immediately; they
never trigger candidate replay. Uniqueness and FK checks keep their statement-end boundary.
The generated comparison uses PostgreSQL for error priority. Shipped nullable arithmetic,
DO NOTHING proposal skipping and batch validation can choose a different error; its existing
outcome and rollback are observed separately. Volatile kernels remain refused; this change
does not make eager materialization safe for volatile side effects or enable a trigger host.
The independent IR reference also recomputes deferred generated columns after UPDATE and
conflict assignments, including typed batch upserts, before validation and RETURNING.
Closed-set failures retain their column identity and active physical row order. Shared row rules stay alive
through native FK actions. Unsupported modification kinds and kernel overloads remain typed refusals.
This factory does not turn those missing capabilities into current-engine fallbacks. The
lowerer emits joins and windows for the factory; SQL catalogue tests exercise them through
real storage and result delivery.

Upsert OLD fetches size and decode exactly the conflicting physical row. A memory segment
that publishes between locator capture and fetch keeps the same row/chunk coordinates and
uses the reader's prepaid bounded output; it does not decode a sparse mask's whole chunk.

The whole execution minimum includes scan resident pages, a serialized read step, downstream
fixed buffers, private per-breaker progress, input parameters and one result frame. Nothing is
partially admitted while waiting for the remainder. Read leases are charged within that minimum;
they move to the source's admitted resident-page budget before downstream memory requests.
Sources cannot grow pinned pages into shared headroom. Optional coalesced reads fall back to
verified ordinary reads when gaps would exceed the bounded I/O step. Retired group roots are
released with their chunk readers rather than accumulating until snapshot release.

Operators keep independent spillable growth grants. A failed growth allocation spills or runs
at the minimum; it never waits for another execution's protected or pinned bytes. Private
progress loans include unused fixed credit and must be repaid before another local loan.
A recipe's explicit positive `loanSlots` also funds private progress for its base owner and
helpers, including variable-output project/filter wrappers. Ordinary project/filter entries
keep zero slots and acquire no extra progress reservation. The complete compound output
bound must reach admission; the largest source value alone cannot bound a constructed row.
Cancellation wakes read/admission callers; pending reads drain before their private I/O lane
and execution grant close. The [governor README](memory/README.md) states the liveness argument,
external progress assumptions and the legacy isolated-grant boundary.
Production memory reads size publication-stable byte/row prefixes through `readHint`,
prepare charged native output buffers, and pass the complete step into `chunk`. Whole
multi-blob values and old/new output overlap are included. `chunk` copies resident rows in
runs of at most 256 rows, ending a run once its values reach 256 KiB (one larger value is a run
alone); between runs it checks cancellation, the snapshot and the memtable's publication, and
asks the shared task clock whether to yield. The provider's conservative
2,048-row/200-column uncompressed reference envelope is about 25.6 MiB including I/O,
before outputs/downstream buffers, so small caps can still
be below the admitted minimum even for small resident input. Legacy direct fixtures keep
the borrowed API; they are not the production memory proof.
Existing join/sort/window spilling remains active. Eligible ordinary aggregation retains certified
fast paths and otherwise starts hybrid hash, spilling new groups under pressure. Variable-state
checkpoints retire the producer before a larger restore admission waits; the integration limits
are listed in the aggregation section below.
The result sink copies selected/dictionary/constant input into owned flat frames, with credit and
charges retained until release; it currently emits no dictionary deltas. It bounds total frame
capacity across columns, honors requested row caps, and permits one oversized row per frame.
Query completion waits
for pipeline/spill cleanup; cancellation also discards handed-out frames.

`testing/storage-core.ts` implements the existing differential adapter over strict committed
`WritePathImpl` writes, the real extent space and page readers. Generated SQL compares it with
PGlite and the current engine across flush/reopen. The frozen Gate B/SELECT-guide catalogue
executes the currently supported statements and separately reports typed refusals. Integer AVG
is compared directly with PostgreSQL's NUMERIC result, including scale.
`scripts/next-executor-bench.mts` measures Node CPU from SQL/lowering through materialized rows
over the real write path and flushed MemoryBackend storage. Ingestion is outside query timing;
this is not the browser Gate B lane.

The full interface contract includes the following:

- `executor.prepare(plan)` compiles a plan once; execute accepts raw values and binds after
  admission. Explicit `bind(values, grant)` also requires an admitted execution budget;
  `execute(request)` runs it over the access contracts: a read snapshot for a query, or an open
  `Statement` for DML, which the executor ends or rolls back. It never commits.
- The executor admits its whole minimum atomically, including reads and downstream progress.
  Extra operator state is spillable. A complete minimum above the whole cap raises
  `MemoryAdmissionError`; temporary pressure waits or spills.
- A plan from another catalog version fails with `PlanStaleError` before anything runs.
- Three completions: `executed` (the plan ran; for DML the statement ended), committed
  (`acknowledgeCommit()`: autocommit RETURNING waits in a charged, spillable spool until then),
  and `delivered` (every frame released; the result grant closes).
- Results are wire-ready frames: a plain-data payload plus a transfer list, about 1 MiB each,
  with per-stream dictionary deltas up to 1 MiB per stream. A frame stays charged until the
  client's credit returns, so a slow client pauses the pipeline. There is no row-count cap.
- The pipeline driver progresses synchronously whenever sources and sinks are ready and awaits
  only real Promises, so a point read whose index blocks and pages are cached runs inside
  `execute` and its frame is taken with `results.poll()`. Long work yields a task (not a
  microtask) every 4 ms, so owner messages are serviced even during a cached scan.
- The frame payload in `result.ts` is the one wire definition (the owner re-exports it); its
  dictionary deltas are per frame, over per-stream dictionaries.
- Scans read access/ segments and the page track's chunk readers (`scan.ts`); a memory-segment
  scan (`memory-scan.ts`) borrows one chunk at a time, passes on async re-pointed chunks, and
  resumes a partial one (a full or denied varlen builder) at `resumeRow`. CHECK and
  generated columns are compiled by `compileTableRules` into the write path's `TableRules`.

### EXCEPT execution (`exec/except.ts`, `exec/except-tape.ts`)

EXCEPT DISTINCT emits one row when its equality class occurs on the left and not the right.
EXCEPT ALL emits max(left count − right count, 0) copies. NULL keys form one class. The hash
counts spill into radix partitions under pressure using the shared spill pool; a bounded
on-disk directory keeps one tail reference per partition. Fully colliding partitions use a
one-class pass. Stored representative ordinals preserve the first left value's float zero
sign, NUMERIC scale and INTERVAL fields across reverse spill-page traversal. Types with
unsupported equality remain typed refusals: locators, blank-padded CHAR and
zero or more than 31 columns. Plain JSON is a PG 42883 type error. The frozen catalogue also executes guide-9 JSON extraction and guide-14/15 calendar/recursive
queries; guide-7/8 JSON construction/aggregation remain refused. The operator/tape budget proof excludes the shared scratch service's
currently uncharged extent-list metadata (B1 owns that follow-up). No public API,
shipped-engine or stored-format change.

### Expression kernels (`exec/kernels/`, `exec/filter.ts`)

- Prebuilt kernels, no code generation. An IR expression compiles once per pipeline instance;
  its output buffers come from the grant at compile time and are reused for every batch.
- Exact types: int32 with PostgreSQL's range errors; int64 as `safe` f64 while every value stays
  within ±(2^53 − 1), recomputed exactly in BigInt64Array otherwise; floats with PostgreSQL's
  overflow, underflow and division-by-zero errors, REAL rounded with `Math.fround`; decimals with
  per-slot scales, never rescaled to a shared maximum. Decimal add/subtract/multiply use f64 while exact, then the int64 and int128
  tiers in 32-bit limbs (no BigInt per value; rows grouped by scale pair, any number of pairs).
  A batch is recomputed with one BigInt per value only when a value of it passes 128 bits, an
  input is already wide, or a product passes the display-scale cap.
- Casts carry their target type (a widened SMALLINT is an INTEGER to the call above it).
  DATE → TIMESTAMP(TZ) is 22008 past 294276-12-31, as PostgreSQL.
- Comparisons follow PostgreSQL: NaN equals NaN and sorts last, decimals compare by value across
  scales, text compares bytes. A dictionary column against a constant is compared once per
  entry.
- AND, OR, CASE and COALESCE evaluate a later argument only on the rows still undecided, so a
  guarded division never divides by zero. Filters narrow a selection vector conjunct by conjunct.
- Numeric arithmetic hot loops are branch-free (a data-dependent branch mispredicts on half of
  random rows): range
  checks look at the batch's largest result after the loop, and a suspicious batch is rechecked
  row by row.
- Memory: output buffers are allocated once per compiled expression; number paths allocate
  nothing per row, and a batch costs tens to a few hundred bytes of small objects (measured by
  `scripts/next-kernels-bench.mts`). BigInt paths (values past 128 bits, int64 past 2^53 in
  casts and comparisons, and ROUND outside its safe-coefficient path) allocate per value.
  Temporal text output also uses bounded transient strings and precharged reusable ASCII buffers.
- `pglite.test.ts` judges generated cases by PostgreSQL itself: every numeric type, casts, NULLs
  with garbage under them, flat/dictionary/constant operands, wide values.
- `ir/functions.ts` (lowering's) is the one table of functions, overloads and casts (R19).
  `exec/kernels/bindings.ts` binds each entry to a kernel or refuses it with a construct key
  (`UnsupportedPlanError`, stage "execute"); `bindings.test.ts` fails on an unbound entry, a
  stale binding, or a kernel binding that does not evaluate. DATE difference and finite timestamp
  difference execute through `temporal-subtract.ts`; temporal output casts use `temporal-text.ts`.
  Finite date/timestamp +/- interval, exact interval EXTRACT and interval duration comparisons
  execute through dedicated kernels. DATE_PART over finite intervals returns float8 separately
  from EXTRACT's NUMERIC result; date/time DATE_PART execution remains a typed refusal. Not implemented yet: other temporal arithmetic and EXTRACT
  overloads, text functions, math functions other
  than numeric ROUND(numeric,int4), most casts from text, and bounded text casts.
  Output casts to unbounded TEXT support integers, NUMERIC (display scale retained),
  PG-shortest float4/float8, boolean (`true`/`false`), date, time, timestamp/timestamptz
  (session UTC), interval, UUID, JSON/JSONB and native arrays. `sql-array-text.ts` is
  the shared `array_out` renderer for casts and FTS renderer2: dimensions, lower bounds,
  element NULLs and quoting survive. The FTS document limit applies only to FTS.
  Text `||` accepts a non-array scalar on either side when the other operand is text.
  `jsonb || jsonb` merges documents (`exec/kernels/json-edit.ts`). BYTEA concatenation remains
  typed-refused; two known non-text operands without
  their own supported overload raise 42883 rather than being silently stringified.
- SQL TIMESTAMP literals preserve source microseconds through parsing, plan clones and expression
  identity; lowering uses integer calendar/fraction fields, not the legacy millisecond Date.
  Parser provenance lives in an internal weak side table, never in published model fields.
  JS Date inputs keep millisecond precision; the shipped engine's precision is unchanged.
  Explicit timestamp precision 6 is supported; other precision modifiers on casts/columns are
  typed lowering refusals until precision rounding and write constraints are implemented.
- SQL temporal text uses PostgreSQL's default styles in fixed UTC, preserving BC years and exact
  microseconds. Timestamp differences use PG's day/remainder INTERVAL fields. Infinite INTERVAL
  results and text stay typed refusals; no stored interval-infinity encoding is added. D1's ISO
  timestamp row-value format is unchanged.
- Two-argument NUMERIC ROUND (`round.ts`) follows PostgreSQL's half-away-from-zero rule,
  including negative scales. Requested scales clamp to -131073…16383; output scale is at least
  zero, NaN/infinities propagate, either NULL argument produces NULL, and a carry beyond
  131072 integer digits gives 22003. Safe coefficients use number arithmetic; larger values
  and rescaling use exact BigInt with a fixed scratch bound and charged wide results, released
  on reuse. One-argument ROUND and float8 ROUND remain typed execution refusals.
- NUMERIC division and modulo (`decimal-div.ts`, `DecimalDivNode`): PostgreSQL's result scale
  (`select_div_scale`: at least 16 significant digits, capped at 1000), rounded half away from
  zero; 128-bit limbs while the scaled operands fit, BigInt past that.

### Table scan (`exec/table-scan.ts`, `exec/pushdown.ts`, `exec/column-target.ts`)

- One table of a snapshot, every segment in row-id order, batches of at most 2,048 rows and about
  1 MiB, the scan's columns in output order (plus a locator column for late materialization).
- Group segments: prune → pushed predicates → decode the selected positions. The filter's
  conjuncts that compare one column with constants (comparisons, `IN`, `IS [NOT] NULL`) go to the
  page format: groups whose statistics rule one out are skipped unread, then per range the live
  rows are narrowed by `select` / `refine` on encoded pages. `select` over a whole range loads
  only the pages the predicate cannot rule out; `refine` (after deletions or an earlier conjunct)
  loads every page its positions touch. The rest of the filter (the residual) runs on decoded
  values.
- On the ordinary batch route, at or above 40 % of a range selected, every column decodes densely (residual columns too) and
  keeps the selection, the residual then narrowing it. Below it only the selected positions are
  gathered; with a residual, its columns are gathered first and the others only for the rows it
  keeps.
- The planner selects encoded-capable scan, project and profiling variants once for a supported
  scalar reduction. Other plans retain the ordinary scan loop, projection layout and profiling
  wrappers, with no page-capability discovery or dispatch per batch. A metadata-only filter
  probe declines residual or mixed pushed/residual filters before building page bindings; it
  does not convert constants or copy their payloads.
- Restricted scalar scan/filter/reduce recipes can instead consume selected encoded pages
  through `page/consume.ts` and `exec/page-consumer.ts`. COUNT reads validity without expanding
  dictionary values; int32 SUM/AVG and ordered float8 SUM dispatch to prebuilt typed kernels.
  Same-type column projections and profiling wrappers forward the capability through existing
  binding maps, including duplicate-column packing, without new per-step mapping arrays. All needed
  pages are loaded and validated before transitions, and complete-step eligibility precedes
  any state change. Eligibility covers predicate-only columns too: dense steps preserve their
  full decode span, while gathers inspect only selected pages. Unproven safe-number pages and
  out-of-line regions retain ordinary loading and validation. A missing column, unsupported
  page/operator, residual, memory segment, locator or refused optional descriptor workspace
  keeps the ordinary batch route. No prefix
  is replayed. The first implementation preserves 2,048-row transition and byte-sizing barriers,
  including ordinary fallback prepayment; it does not remove full-source admission sizing.
  Borrowed pages never cross an await or escape their kernel. Metadata remains accessible
  before payload for a future independently validated exact-summary consumer.
- Shape setup reuses only verified scalar header facts while endpoint pages remain resident;
  install/release/materialization invalidates them. Exact-range byte counts have a separate
  memo. `exec/column-shape.test.ts` compares against header queries with memoization disabled
  and byte counts summed directly from immutable source rows, including gathers. It never
  uses the candidate reader's `varlenBytes` or `gatherBytes` for reference sizing.
  `testing/column-shape-differential.test.ts` extends that comparison over actual cache
  eviction/backend reload, three same-layout groups through one target, all-valid/sparse/all-null
  masks, empty ranges/gathers, genuine >64 KiB out-of-line values, stored gzip, and stored
  dictionary code widths 0/1/2. Reach assertions require each named state and encoding. The
  current writer's 65,536-row group limit cannot emit a 4-byte dictionary code; that reader
  capability is outside this writer-generated comparison. A stale exact-range-size mutant
  must fail byte accounting even when an oversized output could still decode correct values.
- Batches are bounded by their decoded bytes: validity, values or codes, scales, limbs,
  specials, offsets, varlen bytes (full value lengths, out-of-line values included) and
  locators, all known from page headers before any value is read. One row larger than the target
  is a batch of its own. Decode buffers grow with the batches (at least 64 rows, doubling, at
  most 2,048), so a small target takes small buffers.
- Before a batch decodes, the scan reserves its whole working set from the grant: the
  out-of-line values it leases and every buffer it grows. A refusal halves the batch; for one
  row the scan borrows a progress loan (R18.3) for that working set and repays it once the row's
  buffers and values are given back: after the batch's borrow ends, or at once when the
  residual rejected the row. Out-of-line values are
  released when the batch's borrow ends; the scan's own scratch (position lists, selections,
  locators, memory-segment staging) is charged before it is built.
- Pushed predicates on the decoded fallback (below) load the values they read when they
  evaluate, before the batch is sized.
- Long runs that emit nothing (ranges, chunks and groups filtered or pruned away) yield to the
  event loop with a task once 4 ms have passed since the worker's task began (R23, R23.5: the
  one task clock, so `next()` calls and resolved continuations never start a slice).
- Ending: at the end of the table the scan gives back everything it holds by itself; `abort` (a
  cancellation, an error, a LIMIT) does the same at once and repays a loan, never throwing. A
  `next()` still waiting on a read then resolves null: whatever settles after the abort (a reader
  opened, a loan served) is closed or repaid, and nothing more is read, decoded or emitted. A
  loan the abort could not repay because the scan's own read still held loan-backed bytes is
  repaid when that read settles; `close` reports one that another operator's bytes still hold.
- Pushdown (`pushdown.ts`): pushed conjuncts run on encoded pages through the page format's
  read-side pushdown (`compilePredicate`, `pagesMatching`, `select`, `refine`, `chunkMayMatch`;
  "Predicates on encoded pages" above). Where it does not push a predicate down for a chunk
  (interval, json, arrays, mixed-scale decimals, enum order: `compilePredicate` returns null),
  the same comparison runs on decoded values with the executor's kernels, without statistics
  pruning. Semantics are PostgreSQL's either way, so where a conjunct runs never changes the
  answer. `selectMask` (the fused dense filter and aggregate) is not called by any operator yet.
- Production memory segments use `memory-scan.ts` with a publication-stable common prefix
  and caller-owned native buffers. The whole filter remains the residual; sparse selections
  are vectorized before LIMIT caps active output. Direct legacy fixtures can still borrow
  one chunk at a time.
- `table-scan.test.ts` checks generated tables (groups through the page writer, memory segments,
  deletions, columns some groups predate, values stored out of line) and filters, with pushed
  conjuncts on encoded pages or forced onto decoded values, against the same scan with pushdown
  off (decode-then-filter), and that against the source rows; every batch it decodes stays
  within the byte target, and the scan holds nothing once it ends. Pinned tests cover loans
  (repaid on close, on abort, after a failure; sized for a row's value lease and buffers), abort
  at every suspension of a group scan and during a memory chunk's read, pacing over rejected
  rows, and the charged scratch.

### Aggregation (`exec/agg/`)

- `sequence.ts` implements PostgreSQL `string_agg` (text and native byte parameters)
  and `array_agg`, including per-call ORDER BY, DISTINCT and FILTER. NULL string values
  are ignored; each contributing row supplies its delimiter, and a NULL delimiter adds
  nothing. Arrays retain scalar types, element NULLs, dimensions and lower bounds;
  array inputs must be non-NULL, nonempty and identically shaped. Empty input returns NULL.
  Grouped calls (these and the JSON ones) with the same ORDER BY take their order from the sort by
  group (`sharedOrder`, json.ts); a call with another order, or DISTINCT, sorts each group itself.
  `GroupSort` (`group-sort.ts`) does that for every aggregate with an order or DISTINCT: one charged
  store of at most 1,024 rows and 256 KiB, used again for each group, which keeps no repeat of a
  DISTINCT value and is sorted in place of an external sort. A group that outgrows it, or whose
  memory is refused, goes on in the external sort.
  Where every aggregate is DISTINCT over the same arguments, `groupDistinctArguments`
  (`lower/distinct-aggregates.ts`) first groups by the keys and those arguments, so repeats go in
  a hash table and SUM, AVG and COUNT need no DISTINCT. It needs types whose equal values are
  alike (not floats, nor NUMERIC without a scale), and no FILTER or grouping sets.
  Consecutive rows of a group append to one buffer that lives as long as the operator
  (`json-stream.ts`); its spill log opens only when a value outgrows the buffer. `jsonb_object_agg`
  holds a group's members in memory (`json-members.ts`, 1,024 members and 24 KiB of keys) and sorts
  them there; a larger group goes through the external sort by key and ordinal.
  Finished groups wait for each other (`exec/row-batch.ts`): up to 256 rows and 10 KiB of text, JSON
  and arrays go to the checkpoint as one page, and on to the result as one batch. A row over 2 KiB,
  or with a `NUMERIC` past 128 bits, goes alone, after the rows before it. The external percentile
  and restored aggregates hand their groups on the same way (`RowOutput`). The batch never uses
  bytes a step borrowed; without room for it every group goes alone.
  Growing output streams into charged bounded spill fragments. Once measured, the complete
  native result row is admitted before reconstruction; direct output aliases reserve their
  extra independent copies from the same measured row. Cancellation closes every fragment.
  Array bounds follow PostgreSQL's constructor/setter checks; aggregate final bounds wait
  until transition errors (including NULL array inputs) have been considered. Row-local
  data and value-size errors preserve the cursor's complete earlier rows, including under
  pressure and through grouped aggregate delivery.
- Regular expressions (`kernels/regex.ts`): a parsed pattern's NFA defines its matches and groups
  (PostgreSQL's leftmost-longest match and `cdissect`). After eight values, `regex-dfa.ts` answers
  from the bytes of a value: each step from a set of NFA places over a class of characters is
  computed once and then read from a table, and a step reads the character ahead, so assertions see
  both sides. A pattern's tables hold at most 256 KiB, charged to the expression's arena. When they are full
  or refused, or one value takes more than 16 steps a byte, the NFA answers instead.
- Text `||` is strict. A whole `a || b || c` tree is one call, whatever its nesting, and an operand
  cast to TEXT is read as the value itself. `text-parts.ts` prints a batch of joined values (`||`,
  casts to TEXT, `concat`, `concat_ws` with a constant separator, `format` with plain `%s`) from
  column bytes to result bytes, with one writer a column and constants encoded once; `digits.ts`
  writes dates and timestamps of years 1 to 9999. As for JSON, what a writer declines goes to the
  resumable kernel, which stays the definition of the text. TO_CHAR (`to-char.ts`) parses its
  template once, into one step per field (`datetime-template.ts`) or PostgreSQL's walk of digits
  and pattern (`number-template.ts`), and writes a batch the same way. `text-bytes.ts` does so for
  `split_part`, `replace`, trims, pads, case, `translate`, `reverse`, `repeat` and `md5` when every
  argument but the first is constant; the case of a row with a non-ASCII letter is computed for
  that row alone. Array `||` supports concatenation and typed element append/prepend,
  including PostgreSQL's non-strict NULL-array behavior. These kernels copy native array
  headers, bitmaps and payload views without a growing decoded element list. Expanding
  projection output uses the existing resumable complete-row phase; copying and NULL-bitmap
  repacking obey the shared task clock. Row sites outside a resumable project/filter
  (`VALUES`, `ON CONFLICT DO UPDATE SET/WHERE`, `RETURNING`, `CHECK`, stored `GENERATED`
  columns, index keys, join predicates/keys, and defaults) run through the governed,
  memory-bounded `RowExpressionHost` (`exec/row-expr-host.ts`). Existing limitations
  remain: SQL ARRAY constructors/text-to-array casts, BYTEA SQL input/DDL, JSON array elements
  and casts between different array element types are unsupported. Array-to-unbounded-TEXT
  output is supported; array-to-bounded-text remains refused with other bounded text casts. Native stored arrays
  and explicitly typed lowerer byte parameters exercise the supported typed paths.

- `aggregate.ts`: the `aggregate` operator. Each batch maps its rows to dense group ids, then
  every aggregate (after its FILTER and DISTINCT) updates its state. `finish` emits groups in
  first-seen order unless the eligible output top-N below retains only winners. Batches hold
  at most 2,048 groups and about 1 MiB, each charged to the grant
  before it is built and released when downstream is done with it; it yields to the event loop
  with a task every 4 ms, checking the deadline per group inside AVG(NUMERIC)'s divisions and
  resuming mid-batch (it prepares at most what the next batch holds, charged by `bigintBytes`,
  and released as a batch takes it; with several AVG columns one may keep up to a batch's worth
  across a yield or backpressure, still charged, until the next batch or close/abort); after an abort, or once its abort signal fires (checked at every slice and
  after backpressure, R23), it rejects with the reason. Scratch that outlives a slice belongs to
  the operator; module-level scratch is used only within one synchronous call (R23). Without
  GROUP BY there is one row even over no input.
- `group-top-n.ts`: eligible ORDER BY/LIMIT plans select group ids before materializing all
  aggregate results. A charged heap holds at most LIMIT + OFFSET ids and their rank keys; the
  existing sorter orders the winners and applies OFFSET. The first shape has one int32 grouping
  key, COUNT/key ordering including that unique grouping key, constant positive LIMIT + OFFSET
  up to 2,048, and only COUNT or float64 SUM results. Direct projections are allowed; HAVING,
  computed projections, other finalizers, parameter bounds and WITH TIES keep the ordinary path.
  All input rows still update every aggregate, preserving transition errors. Rank scans use the
  shared task clock and release temporary vectors before yielding; cancellation closes the heap.
  `createExecutor({ groupTopN: false })` supplies the benchmark control. Group selection itself does not spill or eliminate its hash table; the factory can
  instead select the external recipe described below. `scripts/next-agg-selection-bench.mts`
  isolates selection and output; `next-executor-bench.mts --whole-compare group-top-n`
  compares the real stored whole query. CPU captures belong in the caller's cache directory.
- `groups.ts`: group ids from open-addressing tables chosen by key type — interleaved
  (key, id) tables for 32-bit and 64-bit integers (int8 by its two words, whatever its
  representation: no BigInt, no Map), an f64 table for floats, xxHash32 over bytes for text (a
  dictionary column translated once per entry), key encoding for NUMERIC and the rest, and an id
  tuple for several keys: direct-mapped (the value ids bit-packed into a slot of a table of at
  most 2^16) while the columns' value counts fit, hashed column by column past that. SQL GROUP BY equality: NULLs together, −0 = 0, NaN = NaN, NUMERIC by
  value.
- A non-NULL flat text key column is interned in one loop per batch with the source's
  DataView made once; keys of 16 to 64 bytes hash through it with the same XXH32, and byte
  equality still resolves collisions. Storage grows on each new key exactly as the per-row
  route grows it, so batch peaks are unchanged; the batch's complete growth is admitted first.
- One int2/int4/date key whose range spans no more slots than the hash table would hold (twice
  its slots, at most 2^22 values) is direct-mapped instead: slot `key − base`, no hashing or
  probing, half the bytes. A key past the span widens it; a range too wide goes back to hashing;
  modes change only between batches, and ids stay first-seen either way. Per-group arrays grow
  2× while small and 4× from 65,536 elements (less fresh memory on the way to many groups).
- With more than 4,096 groups and at least four aggregates over the batch's own rows, the
  operator hands its accumulators the rows stably sorted by group id (LSD radix, 11 bits a
  pass), so each one's state arrays are read nearly sequentially; a group's rows keep their input
  order, which float sums and MIN/MAX ties depend on. Measured faster than a group-row state
  layout for many aggregates (which gained 10–25 %), and not used for few aggregates, where it
  costs more than it saves.
- `states.ts`: struct-of-arrays state per aggregate, no object per group. Integer and NUMERIC
  sums are exact at any size: an f64 part within ±2^52, a 128-bit carry, and past that an exact
  BigInt offset per group that changes only when the carry overflows (or for inputs already
  wider than 128 bits), never per row. A scalar NUMERIC SUM whose stored coefficient has at most
  12 digits (declared precision plus negative-scale expansion) is fused: four accumulators, no
  per-row check. Without GROUP BY, the batches of several such
  columns that qualify (no NULL, every row) are summed in one loop over up to four columns
  (`fusedSums`), and a SUM and an AVG of one exact column share one state. For at most 1,024
  groups, finite flat fixed-scale NUMERIC batches certify each active coefficient below 10^12
  before folding exact integer partials once per group. Flat signed-int64 batches instead
  use two-word integer partials with a signed-overflow check before committing any group. An
  overflow discards all batch scratch and applies the original rows through the exact carry
  path. Both SUM and AVG retain exact totals and counts; saved state does not include scratch.
  Batch MIN/MAX compares safe coefficients
  and stores one winner per group. Their scratch is charged during growth and is not transition
  state. NULLs and selections are respected; mixed scales, specials, wider tiers, failed bounds
  and larger group tables retain the general paths. Accumulator loops
  start from −0 (a double), so V8 keeps them unboxed. Float SUM and AVG follow PostgreSQL's float8pl and
  float8_accum, including their 22003 rules. MIN/MAX ties take the newer value, as PostgreSQL
  does (MIN(1.5, 1.50) is 1.50); int8 and NUMERIC comparisons use words and limbs.
- MIN/MAX over dictionary-encoded text, bytea and uuid compare ranks, not codes (page
  dictionaries are first-seen order): a dictionary small for its batch is ranked by value once,
  and a group's best gets its place among those ranks by a binary search over values when the
  dictionary first meets it. Groups and dictionaries are only ever compared by value.
- `kernels/like.ts`: LIKE/ILIKE and their negations match UTF-8 characters (`_`) and
  arbitrary character sequences (`%`), with default backslash, literal Unicode ESCAPE,
  or disabled escape (`ESCAPE ''`). NULL operands propagate; only selected rows run.
  Matching uses constant-space cursors, no regular expression or decoded whole-row string.
  Default/default-collation ILIKE uses the pinned PostgreSQL C.UTF-8 simple lowercase
  table in `like-case.ts`; explicit C/POSIX folds ASCII only. This is the future database
  ctype hook, independent of host JS Unicode versions. Other explicit collations and
  SIMILAR TO remain typed unsupported. The frontend currently accepts literal ESCAPE only.
  Safe literal patterns can filter dimensions before encoding; variable or invalid patterns
  retain the generic route. Both routes use the same matcher.
  Per the lead's uniform planning rule, LIMIT 0 keeps input unopened; PostgreSQL can instead
  raise constant-folded immutable-expression errors (`SELECT 1/0 LIMIT 0`, or invalid constant
  LIKE). This general planning difference needs one shared constant folder, not a LIKE patch.
- `star-bound.ts` / `star-dictionary.ts`: a terminal one-to-three-inner-join grouped COUNT/float SUM/AVG/MIN/MAX
  may keep canonical TEXT equality IDs through the existing native joins and aggregate.
  Exact domains on the pinned snapshot and enforced single-column primary keys certify
  complete resident join/codebook/state/output grants, admitted together before input opens.
  A bounded proof scans plain keys when dictionary metadata cannot certify them. Proof
  grants close before whole admission. Unknown domains, excessive bounds, unproved uniqueness,
  unsupported parameters, volatile/computed producers or insufficient whole-cap room retain the
  generic route. At most four plain TEXT slots (NULL or <=1024 UTF-16 units, no NUL)
  may enter the exact three-lookup family after shared binding validation and exact parameter-byte sizing. Other bound dictionary recipes retain their old fallback. The
  per-execution check precedes proof reads and includes all parameter/progress bytes;
  a cached plan does not reuse a previous binding certificate. All selected joins stay resident, preserving native per-group float transition order.
  Error-free dimension comparisons, AND/OR/NOT and NULL tests run on original vectors.
  Dimension TEXT attributes may be grouping keys. LEFT joins remain generic: null padding
  needs additional domain and uniqueness certification.
  Group keys become TEXT again before lexical sort/top-N; equality IDs are never lexical ranks.
  `starDictionary:false` is the private diagnostic control, not a public SQL option.
- SUM over int2/int4 reads the decoded Int32Array directly and, while no batch can push a part
  past ±2^52 (a bound on every part, rescanned about once per 2^21 rows), skips the per-row
  check; near the limit it takes the checked loop and the carry.
- `values.ts`: per-group values for MIN/MAX and NUMERIC keys: int8 and interval microseconds as
  two words, NUMERIC as f64 or 128-bit limbs; only coefficients past 128 bits are BigInts, each
  charged at the governor's `bigintBytes` (its size change charged before a replacement). Exact
  sums' offsets past 128 bits are charged the same way, and output estimates use those sizes.
  Int64-family MIN/MAX also charges an 8-byte numeric winner cache per allocated group slot;
  comparisons use it only while both values are safe integers, otherwise comparing exact words.
- NUMERIC results past PostgreSQL's limits (131,072 digits before the decimal point) are 22003
  ("value overflows numeric format") at emission, for `+`, `-`, `*`, `/` and `%` as for SUM and
  AVG; exact intermediates may pass them and come back.
- Adjacent grouped COUNT(*)/SUM(float8) and SUM(float8)/SUM(float8) over direct
  columns use one update loop when both inputs are flat and all-valid. Each SUM keeps its own
  state and input order. The loop stops before a non-finite result; ordinary transitions finish
  the first aggregate before the second, preserving overflow precedence. NULL, dictionary,
  constant, FILTER, DISTINCT and expression arguments keep separate updates. AVG is excluded:
  no AVG state is coalesced by these pairs. These pairs cover 2/2 highcard outputs and only
  2/21 outputs in the wide catalogue shape, whose aggregates all read different columns.
  `createExecutor({ groupedUpdateFusion: false })` selects separate loops;
  `next-agg-fused-update-bench.mts` measures real accumulator updates, and
  `next-executor-bench.mts --whole-compare grouped-pairs` compares whole queries.
- `distinct.ts`: exact DISTINCT through shared value ids. Grouped COUNT(DISTINCT) uses one
  membership bitmap per group when its first active batch uses group ids below 64; it does not
  hash/store each (group, value id) pair again. Values and dictionary-entry hashes stay shared.
  Inputs starting with more groups keep the pair set. Later group growth retains bitmaps for
  ids below 64 and uses pairs for the others, without migration or duplicate membership.
  In the synchronous hash engine, scalar COUNT of TEXT, bytes, UUID and enum labels uses
  `scalar-byte-distinct.ts`: one
  exact membership table with packed byte records, without dense value ids or a second seen
  marker. A byte tag rejects most probes before loading record offsets; table growth reads
  stored hashes in record order. Full hash matches still compare every byte. NULL is ignored; selected/constant vectors
  preserve the first new row, and dictionary codes cache only entries actually referenced.
  Other scalar COUNT arguments keep seen markers; other DISTINCT functions keep the pair set. Bitmap
  arrays, headers and resize overlap are charged before allocation and returned on close or
  failure. These hash kernels do not spill or promise lower memory for every later-growing
  group distribution. The factory currently selects external DISTINCT without an exact complete
  hash-domain proof; hash storage flags do not alter that recipe's minimum. Raw-kernel suites
  retain bitmap/pair and scalar-membership memory comparisons. `groupedDistinctBitmap: false`
  and `scalarByteDistinct: false` select raw hash controls;
  `next-executor-bench.mts --whole-compare aggregation` compares both aggregation levers and
  can record parent/candidate CPU profiles with `--profile`.
  Scalar byte membership also charges buffers, temporary views, headers and old/new growth
  overlap before allocating, and owns copies of borrowed input bytes. It does not add spill or
  guarantee smaller memory for every key width/cardinality.
  `createExecutor({ scalarByteDistinct: false })` selects generic interning;
  `next-scalar-distinct-bench.mts` compares the exact million-row catalogue inputs in isolation,
  and `next-executor-bench.mts --whole-compare scalar-distinct` compares whole queries.
  Further scalar DISTINCT experiments in the component benchmark are diagnostics only:
  `bulk` copies whole input batches, `hashSort` radix-sorts hashes and checks byte equality,
  `byteSort` merge-sorts exact byte keys, and `word8`/`word32` change record transport/layout.
  None met the component median-versus-spread rule, so none is selected by the executor.
  Sorting prototypes cover only flat, all-valid varlen input; the aligned-word prototype also
  requires native little-endian words. These are not new supported execution paths.
- `scripts/next-wide-typed-bench.mts --rows 1000000 --repeats 7` compares the wide
  catalogue aggregation with its plain typed-array kernels, over already decoded inputs.
  Every page has its own first-seen dictionary ordering. Dictionary translation, grouping,
  transitions and final group ordering are timed; scan, storage and SQL are excluded. The
  harness checks every result against the plain kernels and preserves AVG's Sxx transitions.
  `scripts/wide-decoded-fixture.test.ts` also judges all 21 outputs against PostgreSQL.
  These are Node diagnostic measurements, not browser Gate B results.
- Wide typed-state kernels are enabled by default after the corrected IQR rule
  qualifies the retained pre-rebase component captures: 76.731 ms median gain,
  47.153 ms IQR, full delta range [−151.522, −10.609] ms (width 140.913 ms),
  9/9 favourable pairs. The whole query has no accepted reverse regression
  (median −31.575 ms, IQR 398.485 ms, range [−393.799, 195.558] ms, 5/9 favourable);
  this is not an accepted whole-query gain or a new post-integration measurement.
  `createExecutor({ typedLayout: false, packedAverages: false, packedIntegers: false, batchDictionaryMinMax: false })`
  retains the ordinary control paths.
  The existing dictionary-native group table remains responsible for exact key identities.
  One kernel packs five adjacent plain float8 AVG outputs into N/Sx[5]/Sxx[5] records.
  It certifies the entire accumulated finite prefix (at most 2^26 rows, |x| at most 2^400),
  keeps every PostgreSQL Youngs-Cramer transition, and restores independent counts lazily
  when masks change or a batch fails that certificate. Sx and Sxx are never reconstructed.
  A second kernel packs eight outputs (COUNT(*), five SUM(int32), a different AVG(int32),
  and COUNT(nullable int32)) into one 64-byte record per group. With at most 2^21 rows,
  every integer addition stays exact within 2^52. NULL/encoded arguments, more than
  4,096 groups or a longer input restore the ordinary exact accumulators at their original
  update positions. FILTER, DISTINCT, ordered and expression arguments retain general paths.
  The dictionary MIN/MAX experiment first chooses each group's batch candidate by dictionary
  rank, then compares its bytes once with the retained winner. Scratch is bounded by the
  group count plus one batch; it retains no input buffers or global dictionary cache.
  These earlier fused kernels cover 13/21 catalogue outputs (8 integer/count and 5 float AVG);
  text MIN uses the batch reduction, and the other outputs retain their typed kernels.
  State buffers, restoration, resizing overlap and scratch are charged before allocation.
  `next-wide-typed-bench.mts --strategy both --native-only --warmups 10` compares this
  experiment with the ordinary operator and its dictionary-native plain-TS kernel.
  `--controlled-gc` (Node `--expose-gc`) includes synchronous collection inside each CPU
  sample as a separate diagnostic mode; ordinary samples do not force collection.
  `next-executor-bench.mts --whole-compare wide-typed` compares the real stored queries.
- `typed-layout.ts` selects a row-major bank by the functions, direct-column arguments and
  physical types of a numeric aggregate family. Its 32-double records cover 20/21 wide
  catalogue outputs; text MIN keeps the ordinary dictionary candidate reduction. It shares
  N only while all relevant input masks are all-valid, the whole prefix has at most 2^21 rows
  and 1,024 groups, and every float input is finite with magnitude at most 2^400. Integer
  sums then stay exact within 2^52; the stricter version of `packed-averages.ts`'s written
  bound guarantees no float transition can overflow. Every Sx and Sxx update still happens
  in PostgreSQL's original per-group input order. Safe int64-family MAX retains an exact
  numeric winner. Before an uncertified batch, members restore the saved fields at their
  original update positions; no float recomputation, reassociation or merging is used.
  Other aggregate families keep the general implementation. Three all-valid byte dictionary
  grouping keys translate only selected entries and probe their canonical tuple in one loop;
  changing dictionaries, duplicate entries, NULLs, flat inputs and larger domains keep exact
  equality through direct-table growth or the general hash fallback. State, promotion scratch
  and resize overlap remain charged. The bank remains a synchronous transition engine; its
  executor recipe owns admission and the external fallback. There is no runtime code generation.
  `createExecutor({ typedLayout: false })` retains the merged separate-bank control, including
  its older dictionary tuple loops. The component command
  `next-wide-typed-bench.mts --typed-layout --paired --repeats 9 --warmups 10` and the whole-query command
  `next-executor-bench.mts --whole-compare wide-layout --paired --repeats 9` measure adjacent
  AB/BA CPU pairs. Committed `scripts/next-executor-workload/aggregation-layout-paired-2026-11-09.json`
  records the component gain and the inconclusive whole-query comparison, with every pair and source hash.
  `--record-prototype` measures the independent fixed-fixture numeric layout diagnostic;
  its preconditions are not a production certificate.
- Scan statistics hints (future; pre-sizing and AVG Sxx skipping are deferred).
  General high-cardinality hash pre-sizing from estimates is deferred. The exact codebook
  certificate below is a separate bound, not an NDV estimate. The scan would need to supply a conservative NDV
  estimate for the grouping expressions (not merely a row count), its scope across pages and
  dictionaries, and whether a selection/filter invalidates it. A shared dictionary's entry count
  can bound one dictionary key; per-page counts must not be added as if dictionaries were disjoint.
  Composite keys need a joint estimate or a proven conservative product of exact domains. The aggregate must charge any reservation before growth,
  cap it to the grant, and retain ordinary incremental growth when the estimate is absent or low.
  AVG also needs a query-wide finite max|x| and upper row count N, excluding NaN and infinities.
  A written bound must prove PostgreSQL's rounded Youngs-Cramer tmp, tmp²/(n(n−1)), and
  accumulated Sxx cannot overflow for any input order. Per-batch bounds are insufficient:
  once skipped, the omitted Sxx cannot be reconstructed in PostgreSQL's operation order
  when a later batch approaches overflow. Keep the exact path until that proof exists.

- Memory progress: every typed array is charged before construction. `plan.ts` selects a
  complete workspace before opening aggregate input. Fixed-width scalar states have a fixed
  bound. The exact int32 direct-address shape reserves its full table. `dictionary-probe.ts`
  reads complete codebooks for simple stored scan/projection children, interns entries across
  pages by SQL equality, and uses the product of exact domains as a group-count upper bound.
  A memory tail uses the public byte/row-bounded scan of keys and byte-extremum payloads on the
  same pinned snapshot. The probe includes unused/deleted dictionary entries conservatively,
  finishes before aggregation, and releases every native grant before execution admission waits.
  The hash certificate is limited to 1024 possible groups and 2^21 active rows. Its minimum
  includes old/new arrays, tuple and translation tables, ordinary promotion, byte-arena
  compaction and output overlap (`agg/hash-bound.ts`). No float Sxx update is omitted.
  Eligible column aggregates without a certificate start `agg/hybrid.ts`: synchronous
  transitions consume only headroom funded at a cancellable async boundary. A frozen pass
  keeps resident groups and sends new groups to stable hash partitions. A group's transition
  order survives every pass; no float combine or reassociation is used. Completed groups
  wait on an output tape once partitioning begins, so a later handoff cannot leave partially
  populated unary parents.
  Variable state checkpoints preserve every native transition field and DISTINCT member.
  Remaining input is spooled once before producer readers, buffers and grants retire. The
  owner-held snapshot pin survives. Result credit enters the governor's shared idle pool;
  `admitGroup` atomically adopts that credit and admits the remaining restore minimum.
  Already-admitted owned parameters may checkpoint only during this pressure handoff;
  initial oversized-input refusal is unchanged and caller buffers are never reread.
  Pressure-only restoration sorts saved records and suffix input by group key, record kind
  and input ordinal. Exact fields and DISTINCT membership precede suffix transitions; only
  one group is resident. It neither combines partial results nor retries hash partitions
  indefinitely under skew. DISTINCT COUNT merges saved membership with suffix values, then
  applies genuinely new values in suffix ordinal order. Cancellation drains every sort,
  pass and credit wait. Compound saved rows are measured without emitters and fully funded
  before materializing key/state copies; source, literal and owned-parameter envelopes include
  compound keys and duplicate key columns.
  Fixed COUNT/float states with bounded fixed-width keys emit from independent admitted
  I/O credit, including below binary parents. Genuinely ordered DISTINCT and uncertified ordered-set
  aggregates retain external sorting and their private progress owners.
  EXCEPT parent counts, representatives and first-left ordinals are checkpointed before
  retiring its right aggregate; completed left producers are not reopened. Generated pressure
  covers an already-spilled left arm, ALL/DISTINCT, cancellation and exact wide integers.
  Retaining join/window parents now share the same checkpoint registry and restore admission
  with JSON producers. Saved joins preserve match bits and skip consumed build arms; windows
  retain input ordinals before evaluation begins. Computed aggregate arguments without a
  proven materialization boundary still use the external fallback.
  Direct-column FILTER transitions use conservative full-batch growth bounds. Pressure-only
  restoration pays sorting/I/O and a planned bounded minimum; plentiful-memory hash does not
  spool or select that route. The scratch service separately admits its fixed control/metadata
  workspace and keeps scalar extent-chain coordinates per file; the spill suites own that
  service's metadata proof.
  `aggregationProgress: false` retains the unexported parent benchmark control. The Node
  benchmark also accepts `--control-executor` for a pinned main executor over the same
  stored fixture; shared owner contract/error modules must preserve class identity.
  Ordinary hash aggregation still refuses string/array/JSON aggregates (`UnsupportedPlanError`,
  construct `aggregate`, before allocation). Several grouping sets (ROLLUP, CUBE, GROUPING SETS)
  lower to a UNION ALL of ordinary grouped aggregates, one per set, and run as such. Numeric ordered-set-only
  lists retain `agg/ordered-set.ts` as their bounded external fallback. Numeric percentile
  lists may instead use `agg/percentile.ts`: exact dictionary-domain planning bounds at most
  1024 byte-key groups and 2^21 source rows on the same pinned snapshot. The complete typed
  value/null banks, group IDs, partition scratch, key growth and result buffers are admitted
  together before input opens. Hash grouping and per-group rank selection avoid sorting the
  complete input. NULL values are ignored, NaN sorts after infinity (before it for DESC), and
  continuous interpolation uses PostgreSQL's `lo + weight * (hi - lo)` operation order.
  Introselect has a paced heapsort fallback for adversarial pivots. Unknown domains, computed
  sources, types that are not `int4`, `date`, `float8` or a `NUMERIC` of at most 15 digits, mode,
  or a resident minimum that cannot fit keep the external
  recipe; no partly applied push is retried. That recipe orders a percentile's group with
  `GroupSort` (a `NUMERIC` of at most 15 digits as the number its coefficient is), and MODE sorts
  nothing: `ValueCounts` (`agg/value-counts.ts`) counts each different value in a charged hash
  table of at most 131,072 values and 8 MiB. A value it has no room or no cheap hash for ends the
  counting, and every value goes on to the external sort as often as it was counted. `groupedPercentiles:false` retains that recipe for
  diagnostics. The quiet driver includes a decoded, dictionary-keyed percentile component
  alongside the whole `win_median_pct` frames and materialized-row boundaries. Acceptance
  requires paired gains in both that isolated component and the whole frames, with no accepted
  whole-query guard regression; a component cannot promote held whole frames. Timing is
  queued, not claimed from loaded-host tests. Mixed ordinary/ordered-set lists, interval
  interpolation and array/group-key fractions remain explicit refusals.
- `aggregate-pglite.test.ts` judges generated rows and batchings by PostgreSQL, including sums
  across ±2^127, with declared reach; `groups.test.ts` checks the group tables against a model
  past several growths; `review-1.test.ts` holds the review's probes.
  `scripts/next-agg-bench.mts` measures the shapes of measurements.md.

### Hash join (`exec/join.ts`, `join-keys.ts`, `join-table.ts`, `join-filter.ts`) and shared heavy-operator files (`column-store.ts`, `spill-pages.ts`)

- Every kind: inner, left, right, full, semi, anti and mark. A join may also have no keys,
  only a residual (ruling R24.2: PostgreSQL refuses such a FULL JOIN, 0A000, for an
  implementation reason; the result is the LEFT JOIN plus the unmatched build rows): it runs
  over one constant key, so every pair is a candidate and memory stays bounded by chunk mode.
  Equality is SQL's: `=` never
  matches NULL, `nullSafe` keys use IS NOT DISTINCT FROM, floats treat −0 = 0 and NaN = NaN,
  NUMERIC and INTERVAL compare normalized. A residual ON condition is a vector predicate over
  the pairs; FALSE and NULL both reject.
- A mark join's mark is `T IN (build T where build C = probe C)` with SQL's three-valued
  result, exact per column for composite keys. Its output is the probe columns plus one bool
  (the shape lowering proposes for the IR, ruling R17.5).
- Keys are input column indexes; the executor projects key expressions first.
- Key bytes are work in steps (R23.2): every byte hashed, copied into an encoded key or
  compared counts toward a 256 KiB step budget, and a spent step yields when its slice is due —
  inside one key, a collision chain, a mark join's candidates and its compatibility tests. A
  composite key with text or bytes length-prefixes them instead of escaping them (equality
  needs no order). A batch's encoded keys get one buffer of their exact size, charged before it
  is allocated, and each value is copied into it once, in budgeted pieces (no regrowth copies).
- Byte keys of at most 64 bytes hash and compare without a nested generator. They
  spend the same inspected bytes and yield before publishing hashes or acting on a match.
  Longer keys retain resumable streaming, including the second hash and collision cursor.
- The build store and table are allocated from the join's spillable grant. A dense integer key
  is direct-addressed; others use open addressing with the key's words inline. Matched outputs
  reuse probe key vectors for build key columns that are identical in representation.
- A residual that bounds a build value by a probe value (`o.at >= d.day AND o.at < d.day + …`)
  sorts each key's build rows by it once the walk has compared enough pairs to pay for the sort
  (`exec/join-range.ts`, `ir/join-range.ts`); a binary search then finds each probe row's run. The
  index only narrows: where doubles do not stand exactly for the values, the residual still
  decides every pair. When the operators above use only the lowest or highest build value per
  probe row (`min`, `max`, `ORDER BY … LIMIT n`, also after columns all pairs of a probe row share,
  as in `DISTINCT ON (q.sym) … ORDER BY q.sym, q.at DESC`), lowering marks the join (`nearest`,
  `lower/nearest-rows.ts`) and each run is cut to that end and its ties. Mark joins do
  not use the index. UPDATE … FROM takes the first match in build order (`oldestFirst`), so there a
  run is put in that order first: sorted when it is short, through a bit per build row when it is not.
  A spill keeps the order too: resident rows leave from the first chunk on, and a page forwarded
  whole waits for the rows staged before it. `range-join-pglite.test.ts` and
  `join-range.test.ts` check it against PostgreSQL and the nested loop.
- A residual with an OR of equalities (`a = b OR c = d AND …`) gets one hash index of the build
  rows per arm (`exec/join-either.ts`; lowering marks the join `either`, `lower/either-joins.ts`,
  `ir/join-either.ts`). A probe row's candidates are the rows its arms find, a row two arms find
  once, one arm after the other (so UPDATE … FROM, which needs build order, does not use it). The index only narrows: the whole residual still
  decides every pair, so every join kind keeps its NULL rules. A join is not marked when an arm
  has no equality between the sides, when a type's equality is not that of its hashed bytes, or when a
  condition that would no longer run for every pair could fail. `join-either.test.ts` and
  `either-join-pglite.test.ts` check it against the nested loop and PostgreSQL.
- Output demand: an inner join without a residual or filter gathers only the build columns its
  consumer reads, and emits the rest as typed NULL constants nothing reads. The consumer is a
  projection directly above it, or a parent inner join, which passes on its own demand plus the
  columns its keys read. Star-encoded joins use the same demand (the rewrite changes column
  types, not positions). The column store writes a NULL constant as one validity range.
- When refused memory the join partitions 16 ways (grace/hybrid), reads back the partitions
  that fit, spills the rest of the probe, and joins each spilled pair one level down with
  independent hash bits. A partition that does not split, or an oversized mark join, runs in
  chunks with per-probe-row state. A bounded step that exceeds the governor reserve is
  refused with `ValueTooLargeError`; a value fitting the reserve is not a general entitlement
  to every multi-column working set.
- Spill pages (`spill-pages.ts`) are the spill contract's typed layout; every `VectorData`
  variant round-trips. `column-store.ts` is the chunked, charged row store operators keep rows
  in. Zero-column stores still count rows and obey single-chunk limits, so key-only
  joins can reuse their keys without a payload gather. Wide decimal copy accounting inspects
  only decimal columns, preserving mixed numeric, boolean and text payloads. Both are shared exec/ files (ruling R20.2) for aggregation spill and sort runs as well.
  Join abort waits for spill reads, appends and file closes before releasing borrowed pages, stores,
  the spill pool or the grant; `closed` covers that drain, including close failures.
  A read registers its ownership before entering the backend. Cancelled read results are
  discarded while charged, before decoding or resuming load/replay; read leases also fence
  per-run closes. `join-read-fence.test.ts` gates load and replay across read/close failures.
  Oversized staging rows flush immediately, including when their first allocation fits: their
  arenas and page buffers cannot accumulate across partitions and pin a progress loan.
  Join staging checks the shared task deadline between oversized rows, even when every spill
  append resolves immediately; resumption checks abort before copying another row.
  `join-large-row.test.ts` checks generated large TEXT rows against PGlite at 8 MiB and the
  admitted minimum, with a probe connected during build. Two-sided oversized-row chunks
  reserve loading and replay by their peak lifetimes, borrow a single probe row during output,
  and retire loans as soon as live usage fits ordinary pool capacity.
  `join-oversized-pair.test.ts` checks generated neighboring widths and residuals;
  `join-reserve-boundary.test.ts` checks the two-row 850 KiB reproduction and the complete
  six-kind, three-sided width matrix from 65,535 through 1,048,575 bytes against PostgreSQL,
  comparing complete payloads under immediate downstream backpressure.
  Store-to-store gathers bulk-copy fully checked contiguous spans of non-null int32/f64
  storage (including safe int64), across chunk boundaries; other permutations and negative
  row ids keep the ordinary gather. `exec/column-gather.bench.ts` isolates contiguous and
  arbitrary and partition-strided gathers with prebuilt input, untimed warmup and result
  checks. Compare revisions in at least seven interleaved rounds, recording process CPU
  medians, max-minus-min spreads and host load for each run.
- A step's extra room is not room for staging: `#ensureStagingRoom` flushes the other partitions
  until the step's bytes are back, and `Pool.free` returns lent bytes before ordinary overflow. A
  page write's loan is repaid before the next page needs one (`join-staging-loan.test.ts`).
- `JoinRel.keySlots`: a right join may publish the distinct keys of its build side as an array in a
  parameter slot (`exec/key-slots.ts`). `KeySlotTap` collects them as the build runs; the slot is
  filled when the build is complete, before the probe side starts, so a scan or lookup there can
  read `key = ANY(slot)`. Every reader accepts a NULL slot as "no filter": the slot stays NULL when
  the keys pass `keySlotBytes` (64 KiB, or 1/4096 of a smaller cap) or memory for them is refused.
  Scans decide the test when they open (`bindKeySlots`); a `keyLookup` marked `nullArrayReadsAll`
  reads the whole table instead. The key set, like the build, survives a producer phase.
- Inner, semi and right joins publish runtime filters (exact bitmap, split-block Bloom, bounds)
  when the build stays resident; a filter never drops a row that can match, and stops testing
  when it keeps over 90 % of probes.
- Probe continuations check cancellation and the remaining worker-task deadline immediately
  after downstream readiness. An already-resolved readiness promise never restarts the clock.

- Push returns `blocked` when the downstream blocks or a spill write waits; with no spill the
  whole join runs without an await.

### Sort (`exec/sort.ts`, `sort-keys.ts`, `sort-lsd.ts`)

- ORDER BY follows PostgreSQL: NaN above every number, −0 = 0, NUMERIC by value, NULLS FIRST/
  LAST, DESC, text in C (byte) order. Keys are input column indexes.
- Key mode: rows carry the frozen sort-key bytes and five prefix words; byte-key sorting uses an
  MSD radix sort over (prefix words, row id) tuples, refining by bytes only when a key is longer
  than the prefix. Fixed-width keys (booleans, integers, dates, times, timestamps, floats) that
  fit the prefix skip the key bytes: they are encoded straight into the words (direct mode).
  For at least 65,536 direct-key rows, stable 16-bit LSD passes scatter row ids against
  contiguous normalized word columns, skipping digits proven constant. Smaller direct sorts
  and byte keys retain MSD. Both paths use the same normalized order, including NULLs, DESC,
  NaN and exact int64 words; the LSD arrays fit inside the existing sorting reservation.
- The compiled executor's resident full numeric sorts use `sort-columnar.ts`: payload columns
  are stored once, numeric key words are encoded once into typed column arrays, and a stable
  row-id permutation drives one gather per output column. At least 65,536 rows use LSD;
  smaller inputs use a stable merge sort over the same words. Payloads retain NaN and signed
  zeros; normalization changes only keys. Nullable keys use a distinct validity word.
  The guarded path accepts up to four numeric keys and sixteen primitive numeric/text/byte
  payload columns. LIMIT/OFFSET, WITH TIES, other types and internal window/ordered-set sorts
  retain the general sorter. Refusal or reclamation replays the resident rows into its spill
  path before any output. All scratch is charged before allocation, and cancellation keeps
  borrowed output/replay buffers charged until readiness and spill cleanup settle.
  `CompileOptions.columnarSort: false` selects the general path in the same candidate build;
  it is not a separately built parent binary. Dedicated gather arrays now move through
  column-only projections into result frames after the result account charges their full size.
  A whole unchanged tight source chunk can move without gathering. Result adoption retires
  its resident native-buffer charge before publishing the frame; source caches drop their views,
  and capacities are recorded before irreversible detachment. Homogeneous representation
  metadata survives retired chunks, so later partial tails still gather exact int64 values.
  Copied/refused chunks retire at
  borrow release instead. Both retirement and final credit return are idempotent. Ordinary idle
  source holding is returned immediately; the next-gather reserve and progress-loan credit stay
  with the source. Bounded handoff metadata uses a prepaid 16 KiB allowance.
  Partial/padded source
  chunks, unmarked buffers, computed projections and refused result adoption keep the copying
  fallback. `sortOwnership: false` disables this ownership optimization for paired controls.
  Incoming borrowed payloads still copy into the resident store; source-page ownership is not
  transferred by this step. When input is genuinely dictionary-encoded text and the receiver can copy/reclassify it, the
  resident store now keeps codes and an owned byte-exact union of page dictionaries, gathering
  codes once and exposing one immutable dictionary identity through output. Borrow-only
  receivers keep flat outputs so dictionary memory never outlives its source grant. Flat text does not
  acquire a dictionary. Mixed forms, nullable dictionary entries, a 32,768-entry union limit or
  admission refusal replay logical text into the general sorter before any output. Source local
  codes and hashes are never treated as global equality. Translation caches handle appended
  entry prefixes, and dictionary/scratch growth overlap is charged before allocation.
  `sortDictionaries: false` selects the same-build copying control.
  Seeded result-frame histories cover local dictionaries through explicit reclaim, real spill
  and merge, stable wire IDs/deltas consumed after source close, and every column-detachment
  prefix on first/later frames under cancellation or receiver failure. These histories use
  PGlite values (including wide int64, NULLs and UTF-8) and assert account totals at handoff,
  partial detachment, sink abort and idempotent frame-credit return.
  Large resident sorts additionally compress complete normalized key tuples into exact ranks
  when at most 32,768 distinct keys fit. Hash collisions compare every word; 128 collision
  probes or admission refusal decline ranking. Unsuitable keys retain their exact words.
  Stable sorting can omit a suffix only after proving that suffix key is globally ordered in
  arrival order. Remaining fields trim constant low bits and their minimum/range, then pack in
  key priority across word boundaries, retaining NULL, NaN, signed-zero peers and both int64
  words. Packing is declined when it removes no rank, suffix, word or radix digit. Original
  key storage stays conservatively charged until cleanup, including new scratch overlap.
  The typed sorter adopts LSD's finished permutation instead of copying it after an odd pass;
  other callers retain the existing in-place contract. `sortCompression: false` disables this
  stage in the same build. Sort profiles expose packed bits/words, ranked keys, proven suffixes,
  rank refusals and actual radix passes. These are structural diagnostics, not timing claims.
- An ICU `COLLATE` sorts by query-wide ranks from `Intl.Collator` (ties by bytes) when the
  distinct values fit; otherwise, and for JSON and array keys, a value comparator (compare
  mode), in memory and across runs (DECISIONS.md C8). Compare mode reads JSONB and
  array keys as stored. It decodes each row's ICU text keys once, as the row arrives (for a merge,
  once per page), and charges the decoded values to the grant, so a run's comparisons never decode.
- Top-N periodically compacts buffered candidates to the best k rows (WITH TIES kept).
  Once a threshold is available, rows whose first fixed-width numeric key is strictly worse
  are rejected before key encoding. First-key ties and unsupported first-key types retain the
  full comparison. The fixed scalar snapshot is charged and retains no input buffers.
  Up to 65,536 kept rows, it holds its next compaction's store in reserve, so a full
  grant compacts instead of spilling whenever it can hold the kept rows twice. `GroupTopKOperator`
  supports sole ROW_NUMBER() ≤ k and RANK() ≤ k bounds. RANK counts preceding rows and keeps
  every peer at the K-th-row boundary, including across runs. After compaction, each partition
  keeps its K-th key; a raw first numeric key rejects only strictly worse arrivals before full
  encoding. Ties still take the exact full-key comparison.
- Grant-or-spill: sorted runs of typed spill pages, merged with a fan-in the spill pool's room
  allows, in passes when needed; OFFSET rows are counted, not materialized.
- A single key refused by the byte encoder drops its abandoned normalization buffers and
  uses the exact value comparator for existing and later runs. Their physical page schema
  stays unchanged; unused key-tail fields have canonical empty values.
- An oversized row that cannot fit an empty resident store is written as a one-row page from borrowed
  input views. It does not retain a row-store loan while asking the spill pool for credit.
  The input borrow ends only after the append settles. NULLs are canonicalized without
  reading their unspecified payloads; int64 and decimal views keep their exact representation.
  Small rows with bounded native coefficients instead prepay a whole resident/spill step:
  the row chunk, sort scratch, staging and page resize overlap use one loan. Its pool share
  is pinned through the spill and the loan is repaid before source readiness returns. This
  keeps small rows batched rather than creating one page per row. Decoded keys and unbounded
  NUMERIC coefficients retain the direct-row fallback. Backend write batching uses ordinary
  credit only; when only loan credit is left, the spill service writes the supplied page directly.
- Oversized pages use a two-way merge with one complete working step reserved before opening
  either cursor: two input pages, the larger of one spill page or one output row, decoded
  operands, bounded metadata, and a boundary/partition row for WITH TIES or group top-k.
  A scoped pool pin keeps that reservation through intermediate passes and downstream
  readiness. Boundary rows drop their old arenas before replacement. Wide output flushes
  before advancing a cursor, so aligning the next page cannot overlap retained output.
  Intermediate wide runs write one row at a time, checking
  the shared task clock between rows. Observed value widths guard this path: many short
  columns keep their normal batched pages even when a staging chunk exceeds the page target.
  Normal bounded-page sorts keep their existing fan-in.
  When a read needs alignment, its aligned copy replaces the original read ownership instead
  of retaining both pages through output.
- `exec/sort-progress.test.ts` generates concurrent legacy sorts under a full ordinary budget,
  including a second sort waiting without a loan and cancellation at that wait. It checks real
  spill/merge, misaligned reads, five wide TEXT payloads, NULLs, exact int8 and non-finite float
  outputs against PGlite. It covers global and partitioned group top-k and changing which fields
  hold wide values; short-schema histories force an empty resident store, require repayment
  before source readiness, and model a backend that retains its write buffer until close.
  The wide complete boundary-row step fits alone at 176 MiB (128 MiB for plain
  sort). `testing/sort-progress-pressure.test.ts` runs the five-TEXT SQL shape, including WITH
  TIES peers across runs, through real lowering/execution at 128 MiB under resident pressure
  and queued cancellation. Native scalar sort admission also measures each physical
  payload column and encoded key separately: shrinking a source to one-row batches
  cannot remove merge output or the retained WITH TIES boundary row from its minimum.
  These widths size workspace without evaluating expressions or borrowing row images.
  Concurrent executions share one immutable snapshot so their physical input and read minimum
  stay the same. A later snapshot may require a different complete minimum. These are liveness
  and correctness checks, not performance acceptance or exhaustive I/O failure injection.
- Sorter scratch buffers, including the radix histograms, are constructed only after their
  owning charge succeeds. Refusing scratch admission constructs no radix arrays and returns
  the pool allocation made earlier in the constructor.
- Finish work (compaction, the sort, the merge, emission) runs in slices of `YIELD_INTERVAL_MS`
  with a real task yield between them; each slice and each resumption after backpressure checks
  the abort signal (ruling R23). Scratch that lives across a suspension belongs to the operator.

The isolated CPU benchmarks `exec/sort-radix.bench.ts` and `exec/window-sort.bench.ts`
measure prefix sorting and grouped window sorting separately from input construction and
window evaluation. Bundle each with esbuild for Node and run with `node --expose-gc`; `ROWS`
and `RUNS` set the input size and measured repetitions. The grouped benchmark also accepts
`GROUPS`. Compare revision bundles in at least five interleaved rounds. These component
measurements do not establish the whole-query browser performance gates.
`exec/sort-direct.bench.ts` isolates fixed-width key normalization on prebuilt batches,
checking every word against frozen sort-key bytes outside CPU timing.
`exec/topn-filter.bench.ts` compares encode-first and raw-filter-first on prebuilt batches
with a fixed threshold; use `MODE=encode` and `MODE=filter` in interleaved rounds.
The `exec/sort-lsd.bench.ts` comparison accepts `MODE=msd`, `lsd` (contiguous columns), or
`lsd-tuples` (the rejected strided prototype), and `SHAPE=u32`, `u64`, or `gate` (the Gate B
float64/int64 keys). Compare `ROWS=100000` and `1000000` in at least seven interleaved rounds,
recording load per run. The component excludes key preparation; whole-operator comparisons
include it. Validation checks all normalized words, row multiplicity and stable ties untimed.

`scripts/next-sort-columnar-bench.mts` runs against compiled `dist` in Node. Its default W1M
workload measures the sort and window catalogue shapes, with `--only` selecting cells.
`--component` captures the actual numeric sort input once before timing, then measures the
isolated operator; `--fixture <v8-capture>` reuses an existing predecoded capture;
`--catalogue` checks all executing frozen small catalogue cells for regressions and records
registered refusals. `--compare-stage ownership` compares dedicated output transfer disabled
versus enabled in the same build; `--compare-stage dictionary` disables/enables code
preservation with ownership enabled in both arms. `--compare-stage compression` selects exact
key compression while preserving dictionaries and ownership in both arms. The default `numeric` disables/enables the entire typed path.
Neither comparison claims a separately built parent runtime. `--with-results` includes the
ordinary result sink in the isolated component; use it for ownership and dictionary comparisons.
`--verify-only` checks complete output equality without running timing pairs. Use `--pairs 9 --output <file>` (at least nine adjacent AB/BA pairs).
Every sample records all-thread process CPU including GC, wall time and host load. Complete
disabled/enabled output hashes are checked before and after timing. Acceptance uses delivery
and release of columnar frames; a second paired measurement includes JS row materialization.
Input construction and output hashing are outside both clocks. The median paired gain must
exceed the type-7 paired IQR, with at least seven of nine pairs favorable; other shapes must
not show a reverse-direction regression by the same rule. Scratch defaults to `os.tmpdir()`;
set `TMPDIR` to a cache directory on quota-constrained hosts.

`exec/window-order.bench.ts` isolates the five Gate B windows' actual grouped ordering,
including sort scratch and peer construction. It shares prebuilt batches with `window.bench.ts`
through `window-bench-fixtures.ts`. Full permutation, stable ties, partition membership and peer
flags are checked outside timing. Run with `ROWS=1000000 RUNS=7`; both harnesses record process
CPU and host load. Whole-window runs use `SORT=0 BENCH_JSON=1`. Bundle with esbuild for Node;
keep output and `TMPDIR` under a cache directory. `scripts/profile-exec.mjs` brackets the measured
operator region after construction and warmup; use it under `node --cpu-prof` for a separate
whole-process diagnostic. `scripts/exec-profile.mts` reports self samples and exclusive phase
shares from region profiles. Sampled wall duration includes descheduling and is not phase CPU.

The older `window.bench.ts` and `window-order.bench.ts` layout diagnostics accept
`LAYOUT=sql` (default), reproducing the frozen SQL's six-column top-k and five-column rank
projections, or `LAYOUT=compact`, selecting the historical three-column operator shape.
Those layout controls do not select a variant in the paired gather harness.

`window-gather.bench.ts` isolates held-row construction from prebuilt, sorted partitions;
every copied value is checked before timing. It always starts from the SQL layout and
alternates parent/candidate order, recording CPU and host load per run. After bundling for
Node, use `ROWS=1000000 RUNS=7 node --expose-gc <bundle> rank topk` for input compaction, or
`COMPARE=amounts ROWS=1000000 RUNS=7 node --expose-gc <bundle> lagLead` for materialized versus
scalar literal offsets. It does not read `LAYOUT`.

`window-eval.bench.ts` separately isolates the running float SUM and moving float AVG kernels,
with bounds measured separately and exact ordered-addition checks. Its buffers and sorted
partitions are prebuilt.

For full-query parent/candidate CPU comparisons, run `scripts/next-executor-bench.mts` with
`--frozen --rows 1000000 --repeats 7` and either `--compare-window-inputs` (input compaction)
or `--compare-window-scalars` (literal amounts). Select the frozen cells with `--only`, for
example `--only win_rank,win_topk_row_number` or `--only win_lag_lead`. These controls alternate
variants and require complete output digests to agree. Ingestion is outside timing;
preparation, execution, materialization and cleanup remain inside.

`scripts/next-executor-bench.mts --frozen --profile all` records one V8 region for every executing
catalogue cell, after ingestion and CPU rounds. Dataset size/scale, seven-round samples, per-run
load and source hashes accompany the results. The consumer shares the correctness adapter's
dictionary expansion and prepares flat descriptors once per frame. The fixed retail fixture is
not a scaled Gate B timing. Smaller diagnostic scales screen all cells; target comparisons need
the target dataset and the separate 1M-row component runs.

### Windows (`exec/window.ts`, `window-sort.ts`, `window-frames.ts`, `window-stream.ts`)

- Prefix counts, ordinary and bigint sums, promotion, and long moving-frame aggregate scans
  check the shared task clock inside bounded chunks. Resumptions after a task yield check
  cancellation before continuing the kernel. Short streamed frames keep a synchronous path.

- Float RANGE offsets follow PostgreSQL's `in_range_float8_float8`: NaN peers compare equal,
  NaN sorts above infinity, and NULL validity stays separate from numeric values. Infinite
  offsets retain PostgreSQL's infinity rules on both resident and streamed paths. NaN and
  negative offsets are rejected with SQLSTATE 22013; positive infinity offsets remain valid.

- One task clock per worker (`exec/pipeline.ts` `TaskClock`, ruling R23.5): the driver, scans,
  aggregation, join, sort, top-k and window all yield once `YIELD_INTERVAL_MS` has passed since
  the worker's task began, and keep no slice start of their own, so several operators in one
  task share the one bound. The clock is stamped only when a `yieldTask` resolves and at the
  owner's task entry points (the server's message dispatch): never in `drive()`, an operator's
  entry or a resolved promise. A missing stamp yields early, never late.
- `WindowOperator` evaluates a `window` rel. Its rows are ordered by (PARTITION BY, ORDER BY),
  then evaluated one partition at a time. Output is the input columns, then one column per
  function.
- The grouped sort (`window-sort.ts`) orders them when it applies: at most one PARTITION BY
  column of text, bytes, an integer, date, time or timestamp type, and ORDER BY keys that are
  all fixed-width numbers, dates or times. Rows are held with a partition id (a dictionary
  column translated once per dictionary) and their keys normalized to two 32-bit words each;
  partitions are ranked by value and rows placed by an LSD radix on the rank (no comparisons),
  then each partition by an MSD radix on the first key (skipped when the rows arrive in order),
  ties ordered by the other keys. Each row is gathered once, in order. A partition column
  nothing else reads is neither stored nor gathered: it goes out as a constant vector of the
  partition's value.
- Otherwise the sort operator orders the rows, and the grouped sort moves its rows there when
  the grant refuses its memory.
- Functions:
  - ranking: row_number, rank, dense_rank, percent_rank, cume_dist, ntile;
  - values: lag, lead, first_value, last_value, nth_value, over any type;
  - aggregates: count, and sum, avg, min, max of integers, floats and NUMERIC, and the variances
    (var_pop, var_samp, stddev_pop, stddev_samp) of floats. Lowering builds the integer and
    NUMERIC variances from count(x), sum(x) and sum(x²) (`lower/variance.ts`).
    NUMERIC results are exact on both routes, with PostgreSQL's display scales and no typmod.
- Frames follow PostgreSQL:
  - ROWS, RANGE and GROUPS, with offsets. RANGE offsets require one supported ORDER BY key; a NUMERIC or INTERVAL ordering key with an offset is not yet supported, independently of the aggregate argument;
  - an INTERVAL offset over a DATE, TIMESTAMP or TIME key (`window-interval.ts`): each row's target
    (key ± offset) is computed when the row is read, and never falls behind the one before it, as
    PostgreSQL's frame edges only move forward. The streamed route keeps the targets in its ring;
  - EXCLUDE CURRENT ROW, GROUP and TIES;
  - for a non-NULL row, RANGE offsets treat NULL keys as below every value (NULLS FIRST) or
    above every value (NULLS LAST).
- Float SUM preserves a first negative zero; SUM(real) rounds each transition to binary32.
  SUM and AVG reject finite-transition overflow with SQLSTATE 22003, including AVG's hidden
  `float8_accum` variance-state overflow. The variances finish the same state
  (`float8Variance`); PostgreSQL's float8_combine has no use here, as no state is ever merged. NaN and infinite inputs follow PostgreSQL's transition
  rules. Moving and excluded frames recompute their ordered members; head-anchored frames
  read cumulative state directly, without subtracting zero. Prefetching defers an error until
  an emitted frame consumes that prefix, so unused cumulative overflow cannot reject a valid
  singleton frame. Resident evaluation records charged error bits by output row; streaming
  flushes its valid prefix before raising a later frame error. LIMIT/OFFSET and blocked cursor
  close can stop at that prefix, even within a batch. An exact global window order survives
  column-only projections without a redundant sort. Matching partition/order prefixes reuse
  globally ordered window output and demand frames incrementally. The grouped sorter ranks
  partition values ascending with NULL last; other inputs use the general ordered sorter.
  Result-key, direction/NULL/collation mismatches and computed output barriers retain their
  blocking sort and demand every input frame. A LIMIT that consumes the window directly can stop
  after its requested rows. An intervening sort can instead raise an overflow on a later frame:
  for example, `sum(x) OVER (ORDER BY id) > 0` with an outer `ORDER BY id LIMIT 1` can fail where
  PostgreSQL returns the first row (`WINDOW_OUTER_ORDER_LIMIT_EAGER_OVERFLOW`). This applies to
  NUMERIC windows too. The three float states per function and AVG's
  streamed variance ring are
  charged before allocation. Exact integer sums retain their prefix path.
- int8 values stay exact past 2^53 on both paths, as bigints where a double would round:
  sums, MIN/MAX, and RANGE keys and their offsets (RANGE over int8 compares exactly). COUNT
  counts non-NULL rows only. Bigint state derived from int64 values is reserved at 48 bytes per fixed-capacity
  slot (up to 128-bit sums), including promotions caused by sums of safe inputs. The resident
  path reserves a conservative bound before evaluating and streams on refusal. Streaming bigint
  arrays grow at explicit capacities, with replacements charged while old arrays are live
  (governor rule 4). Result references are dropped before their charge is released.
- lag and lead accept negative offsets (lead(x, −k) looks back), resident and streamed.
  The private SQL lowerer accepts integer expressions and NULL offsets, parameters, optional
  ORDER BY and frames, and resolves value/default to R19's PG anycompatible common type.
  Scalar offsets run only for demanded output rows. Defaults run only on their out-of-range
  targets, after earlier rows reach the consumer;
  resident shifted segments and the streamed selection are charged and owned through readiness.
  Column and scalar-expression offsets retain the existing resident-only partition limitation. The published parser's
  constant offset/default and ORDER BY restrictions are unchanged.
  AVG of integers returns PostgreSQL NUMERIC, with the same exact-sum finish as grouped AVG.
- A partition is held in memory and evaluated over typed arrays while the grant holds it, up
  to `streamRows` (4,194,304) rows.
- A larger streamable partition, or one the grant cannot hold, streams from its spilled pages.
  NUMERIC aggregates keep a charged start-row index per spill page and read frame members by row address. A ROWS suffix of NUMERIC values does not need the whole suffix in memory or a counting pass. On the other paths:
  - ROWS frames and running aggregates keep the frame's rows;
  - RANGE and GROUPS frames keep the peers plus the frame's extent;
  - frames that need the whole partition (UNBOUNDED FOLLOWING, ntile, percent_rank,
    cume_dist) read it twice, counting first.
- A few combinations cannot stream: a column-valued lag, lead, ntile or nth_value amount;
  nth_value past 4,096; and float sums or non-NUMERIC MIN/MAX over a moving frame that ends at UNBOUNDED
  FOLLOWING. Such a partition must fit the grant.
- A NUMERIC argument whose values in the partition share one scale, with no NaN or infinity, and
  whose largest coefficient times the row count stays below 2^52, is read as integers: sums are
  prefix sums, and AVG divides them in 32-bit words with PostgreSQL's scale (`decimalAverages`).
  Any other NUMERIC partition is computed value by value (`DecimalFrame`), as are MIN and MAX of
  NUMERIC under EXCLUDE.
- Resident MIN and MAX over a sliding frame without EXCLUDE keep a queue of candidates in the
  partition's prefix array, so a row is read once however long the frame is. Of 0 and -0, which
  compare equal, the result is the last in the frame on every path, as in PostgreSQL.
- Partition and peer boundaries are found a batch at a time, column by column. Integer sums
  and counts use prefix arrays reused across partitions; float frames follow the transition
  rules above.
- Arrival, the per-partition kernels and emission run in slices, checking the abort signal
  (ruling R23).

### Owner and client protocol (`owner/`)

The internal owner client is `ProtocolClient` (`owner/client.ts`). Its explicit columnar export
API is `exportStream(sql, params?, { session?, windowBytes? })`. It is not a published package API.
It accepts queries, including queries in a session, and rejects modifying/control statements.
`query()` and the existing cursor retain their current lifetimes and 1 MiB source target.

Buffered `query`, `send`, prepared `execute` and transaction-control calls accept an
optional `signal`. Facade-owned call options also identify mutation intent; an
explicit transaction's statement result remains provisional. An abort before posting
sends nothing. Once posted, cancellation waits for the owner's terminal reply.
Only confirmed `MINNOW_CANCELLED` maps back to the original signal reason; a
successful commit or a different failure keeps its actual outcome. The owner's
call to `commit()` is the boundary. Cancellation listeners end with the request,
and cancellation intent survives a resend of its original identity. Manual wire
cancellation retains `CancelledError`, code `MINNOW_CANCELLED` and SQLSTATE57014.
No published facade or export map changes here.
`attachSignal(seq, signal)` binds an already-issued facade task to the same pending
state; callers combine scope and call signals before binding. The task returned by
`send` has a separate `retired` promise: keep copied input leases charged until it
resolves, since a caller Unknown may precede a retry. Retirement means this client
will not resend that input; it does not prove commitment. `cancel(seq)` records
intent, so reconnect resends cancellation with the original identity. Typed writes
and COMMIT (including known SQL/prepared COMMIT) identify mutation intent directly;
other SQL effect classification belongs to the facade, not a SQL-text guess here.
A sent classified mutation that becomes unreachable rejects with `OutcomeUnknownError`
and keeps its wire sequence unresolved for late terminal collection. Late result
frames return credit without being decoded or retained. A mutation rejected after
ledger expiry gets `OutcomeUnknownError` with the original typed expiry cause.
A committed replay with requested RETURNING rows gets `CommittedWithoutResultError`
and original counts, rather than an empty result or a cancellation reason. Whether the write
returned rows is saved with its outcome when it commits (durably, with its counts), so this holds
for prepared statements and when the replay no longer plans, such as after a column it returned
was renamed. The outcome also keeps the write's command tag, so a replay reports `INSERT`,
`UPDATE` and so on with its original row count even when it no longer plans. A resend refused
during a snapshot restore is answered from that saved outcome too, and is not planned: a plain
write gets its original command tag and counts, a write that returned rows gets
`CommittedWithoutResultError`, and a saved failure gets `RecordedFailureError`. The
refusal applies admission's checks first: a resend past the retry window gets
`RequestExpiredError` whether or not a restore is in progress, and a duplicate whose original is
still running waits for it instead of being told that nothing took effect. A duplicate of a
statement inside a transaction that is still open, whose RETURNING rows were asked for, gets
`StatementWithoutResultError`: its rows are lost, and it takes effect only if the transaction
commits.
Never-sent requests retain proven no effect; low-level reads keep their existing
reachability errors. `ProtocolClientOptions.errorRegistry` copies client-side domain
prototypes once, with owner builtins protected. Wire code, SQLSTATE, identity fields
and bounded causes survive rehydration without importing the executor into client.

```ts
const stream = client.exportStream("SELECT * FROM t");
const columns = await stream.columns; // resolves with the first reply, before iteration completes
try {
  for await (const frame of stream.frames) {
    try {
      // Consume frame.payload's physical vectors. A dictionary column's codes use
      // frame.dictionaries.locate(id, code); entries remain bytes, not decoded strings.
      consume(columns, frame.payload, frame.dictionaries);
    } finally {
      frame.release();
    }
  }
  await stream.done; // the owner's StatementSummary; it never waits for buffer returns
} finally {
  stream.close();
}
```

Credits return when the iterator hands out a frame, at the existing piggyback/half-window/timer
pacing. Only `frame.release()` relinquishes its buffers. It is idempotent and transfers all
frame-owned buffers, even for a tiny frame that ordinary results would clone. After release,
its typed views have length zero or throw `TypeError`; callers must not use them. Plain JS value
arrays are copied values, not recycled storage. Per-stream dictionary deltas are copied into
compact client storage before frame handout, so later codes remain readable after earlier frames
are released. These dictionary chunks are shared stream storage, not frame-owned views.

`close()` (also iterator `return()` on a break) ends normally and relinquishes queued frames;
`cancel()` aborts iteration. Closing/cancelling before a request is sent rejects it locally with
`CancelledError`, without replaying it after connect. Only one iterator `next()` may be pending.
Both preserve frames already handed to the consumer, which remain
valid until that consumer calls their release. A reconnect/owner change fails an already-started
stream with `SessionLostError`; it never replays frames already received. Old frame handles
capture their original connection. Releasing one after reconnect, client close or owner change
still detaches locally, and never sends its capabilities to the replacement connection.

Each connection creates its return pool lazily on its first export. It is charged to that owner's
governor, capped at 4 MiB (twice the default credit window, regardless of larger user prefetch),
and closed on connection teardown. Only this explicit export path rounds the terminal scan’s dedicated native output
into 8-byte-aligned classes: four steps per doubling above 32 bytes (at most 25% slack above
the small classes). Logical row counts and varlen end offsets do not change. Every typed view
still starts at zero and covers its entire exclusive buffer; padding is zeroed and included in
scan reservation, frame credit and pool charges before allocation. No short subviews, page,
cache, dictionary or slab buffers are made transferable. The sink accepts a padded source
buffer only when its full size matches the source's declared capacity policy and ownership set.
Dictionary deltas and fallback frame copies retain exact sizes. Returned buffers are indexed
and evicted by physical size class under the same cap; take still checks
the exact physical size and detachment. Only explicitly relinquished buffers enter that cache.
Ordinary query/cursor lifetimes and exact output sizes remain unchanged.

Capabilities are one-use and bounded; expired, duplicate,
unknown-capability, detached or wrong-sized returns are dropped. This is a cooperative-client
contract: a valid capability, original sender detachment and an exact size establish protocol
provenance, not physical backing-store identity. A compromised receiver can return a different
same-sized buffer with an unused valid capability. Real transfers still detach released views,
and reused storage is cleared, but the pool cannot authenticate that it received the original
backing store. No lost return is awaited. Client-held
frames after credit are client memory: the cap bounds returned idle buffers, not arbitrary caller
retention. A terminal full-table export can use the larger 2 MiB target and decode directly into
exclusive returned output. SQL's names-only identity projection forwards that ownership and keeps
its profile counters; computed/reordered projections retain the copying path. No page-cache or
slab buffer is eligible. Protocol version 6 adds the explicit mode, capability lists and independent
`returnBuffers` signal; old versions are refused during handshake. This is a wire-only change,
with no stored-format change.

The quiet-host acceptance command is:

```sh
TMPDIR=/home/eric/.cache npm run benchmark:export:gate-a -- --seed=0xb2a00001
```

It uses the production `exportStream()` route for five cold exports of 1,048,576 rows × 200
columns. All 17 stored groups (16 exported plus the outside hot group) are independently
written. The seeded generator cyclically permutes the historical wide generator's global row
indices; it never copies a generated group's encoded extents. Existing copied-group profile
comparisons retain their old data and are labelled separately.

Completed file-store images are cached beneath `os.tmpdir()/minnow-gate-a/seed-…/`, keyed by
seed, dimensions and generator/storage source fingerprint. Every use verifies a streamed
SHA-256 inventory of data, log, roots and descriptors. The image is imported into OPFS outside
timing; cached files are never opened for writing by a rerun. Seed and aggregate fixture hash
appear in every pass and the final report. Preparation publishes a completed image atomically;
an incomplete or changed cache cannot supply an acceptance result. No supported stored format
changes here.
The private installer accepts only an empty disposable target and initializes its native fence
before copying the four cached payload files. Epochs are target-local, never imported from the
source. It refuses an occupied directory unchanged. The durable-format registry participates in
the fixture fingerprint, so profile changes invalidate the cache. Setup is outside measurements;
this adapter is not an application snapshot loader.

The command requires Linux cache-control tools, installed dependencies and Chromium. It records
load1 at startup, after fixture preparation, each second while the runner is active, and before/
after each measured pass. Any unavailable, negative or greater-than-1 sample refuses the result,
even if load later falls. This includes the benchmark's own load; no core-count normalization,
waiting for a better sample or selective pass removal occurs. First-time generation can itself
make the run refuse. `--prepare-only` can populate the same cache beforehand, without producing
performance numbers. Reruns verify and reuse it.

The runner captures diagnostic output under `os.tmpdir()` and publishes metrics only for a
quiet, complete five-pass run with matching fixture identity, the real owner API, and at most
1 MiB OS residency before each cold pass. Exit 0 means every pass meets 190k rows/s and baseline
+256 MiB RSS; exit 1 records a quiet run that misses a target; exit 2 refuses publication because
of load, fixture/runner failure or missing evidence. Frame release is prompt. The fixed campaign
RSS baseline, 200-ms peak sampling and worker-only CPU scope remain explicit in the report.
Fixture catalogue/snapshot descriptors still replace B3 root discovery; client row objects and
5M completion are outside this command. This is an export acceptance checkpoint, not cut-over
or full-database-open acceptance.

The p2v dictionary-sizing diagnostic profiles the existing size-class export path and keeps
both rejected experiments in `scripts/browser-perf/experiments/dictionary-sizing-result.json`.
The profile/comparison fixture independently generates one group, then copies it to distinct
addresses: it is explicitly separate from the acceptance fixture above. Across five setup-excluded
worker profiles, native read/wait was 17.4% median [15.4, 21.3]; the top named JavaScript kernel,
`codeBytes8`, was 7.7% [7.1, 8.2]. Sampling can attribute native wait to `read`; this is not a CPU
partition or proof that native read is the next CPU lever.

The isolated Node component calls real `varlenBytesOf` for uint8 dictionary pages (33,554,432
logical rows per case, all-valid and sparse NULLs), checks independent source-length totals,
and interleaves five fresh-process rounds. CPU and wall clocks exclude setup and warmup.
The unrolled all-valid loop improved component process CPU from 227.188 [216.024, 238.516] to
132.048 [127.010, 137.467] ms, but whole Chromium `exportStream()` worker CPU regressed from
8.47 [8.45, 9.56] to 8.89 [8.45, 10.28] s. Whole-export rows/s fell from 82,440
[64,478, 86,723] to 59,623 [42,734, 79,311]. Those loaded-host results reject adoption;
they do not replace the earlier campaign or establish absolute throughput. A smaller all-valid
split improved component medians, but the gain did not beat the larger full CPU range, so it
was rejected before another whole-export run. Production decode remains unchanged.

To reproduce an experimental kernel, apply exactly one archived patch to a clean checkout,
then run the component or real-API comparison below; revert that patch afterwards. The browser
comparison selects only the baseline/candidate kernel in one persistent worker. That selector
may itself affect optimization; the component and whole-export scopes are deliberately distinct.

```sh
git apply scripts/browser-perf/experiments/dictionary-unroll.patch
npx vite-node scripts/dictionary-size-bench.mts --compare=53ec3457 --assert-gain
MINNOW_EXPORT_DICTIONARY_COMPARE=1 MINNOW_EXPORT_DISTINCT=1 npm run benchmark:export
git apply -R scripts/browser-perf/experiments/dictionary-unroll.patch
```

Use `dictionary-split.patch` for the second component experiment. `--assert-gain` rejects a
median process-CPU gain no larger than either full range, independently for both NULL shapes.
These are diagnostic benchmarks, not timing tests in the unit gate. `MINNOW_EXPORT_CPU_DIR`
can name a directory for raw CDP profiles; otherwise ordinary Playwright attachment retention
applies. All automatic scratch uses `os.tmpdir()`.

For the production API benchmark, set `MINNOW_EXPORT_OWNER_API=1` with
`MINNOW_EXPORT_DISTINCT=1 npm run benchmark:export`. It performs five cold OPFS exports through
`ProtocolClient.exportStream()` in one persistent owner process and reports RSS against one fixed
post-setup baseline. `MINNOW_EXPORT_OWNER_COMPARE=1` instead interleaves five API/control pairs;
the control is explicitly the historical bench handle, on current executor code. Both release
frames promptly. A pass's wall time runs from the API call through iteration, releases and `done`;
CPU is the dedicated worker's setup-excluded CPU, excluding the page consumer. The owner server,
composition, SQL lowerer, executor and client are real. Fixture catalog/snapshot descriptors
replace B3 catalog/group-root discovery, and client row objects are excluded. Encoded group roots
are prepared as warm fixture metadata before timing; execution still uses the normal charged
metadata parser and read admission. Payload reads retain their original OPFS/cache/pool path.
These measurements
are not a full database-open benchmark or quiet-host Gate A acceptance. The harness records
its own observation overhead; pull/drain sub-times are uninstrumented, reported as zero.

`MINNOW_EXPORT_POOL_TRACE=1` selects the production API and adds benchmark-only return-pool
observers. Five persistent 1M-row passes count exact positive-size requests and byte-weighted
hits, by exact size. Misses distinguish a pending return of that size, a previously returned
size, and a new size (in that order). These categories describe availability, not a proof that
all previously seen sizes were evicted. The first pass also captures a bounded prefix through
200 frame issuances. This instrumentation adds allocations and is excluded from CPU/RSS
acceptance measurements. It changes no production pool policy.

`scripts/pool-trace-bench.mts --compare=REV --trace=scripts/browser-perf/experiments/pool-requests-prefix.json.gz
--cap-mib=16` replays that frozen prefix in five alternating fresh-process rounds. It measures
actual ReturnPool request, allocation, synthetic byte fill, real two-way transfers, capability
validation, clearing and eviction. Loading, warmup and GC precede the timer. Baseline replay
checks every captured hit; candidate replay changes only the bounded cap. Recorded issue IDs
are mapped to replay capabilities. The benchmark checks detachment and zero charges on close;
its synthetic values are not a differential proof of executor output. It excludes IO, decode,
frame assembly and MessagePort latency, so it cannot establish whole-export performance.
The checked-in `pool-trace-result.json` records the negative 4-to-16 MiB result: a higher hit
rate did not improve CPU beyond the spread. The production cap remains 4 MiB.

`scripts/pool-trace-bench.mts --compare=REV --trace=scripts/browser-perf/experiments/pool-requests-prefix.json.gz --bucketed`
compares exact and quarter-power-of-two sizing under the same 4 MiB cap. It records charged
slack, hit rate, process/thread CPU, wall time, and sampled Node RSS (absolute loop peak and
growth from the post-warmup/GC baseline). The rounded policy in this component is a small
bench reference; generated tests compare the production policy against independently enumerated
classes. It is not a full vector/decode benchmark.
`MINNOW_EXPORT_POOL_COMPARE=1` instead drives five real `exportStream()` AB/BA pairs. Both
routes use current code, differing only in capacity policy; each starts with an empty bounded
pool on the same connection. Unstarted/late returns are expired, never awaited. Minimal
request/hit counters are included in both routes' timings. It does not use the historical bench
handle. Normal `MINNOW_EXPORT_OWNER_API=1` retains pool contents across all five passes.
The committed `output-classes-result.json` includes the first paired campaign's slow final
candidate; overlapping whole-export ranges do not establish a quiet-host Gate A result.

The component `scripts/vector-materialize-bench.mts --compare=REV` separately measures resident
page decode, vector shape setup and fresh dedicated output allocation, excluding storage,
framing and transfers. It permits source dictionary codes in every column/range; ResultSink's
per-stream dictionary cap and returned-buffer transport are outside this component.
`--returned` is an exact-sized component control using the actual charged 4 MiB ReturnPool: decode and take/clear are timed per
200-column batch, while two real structured-clone transfers and capability issue/return run
outside those timers. It models prompt cooperative return, not MessagePort latency or the
production pool hit rate. The fresh mode's timer covers its complete loop. Separate modes are
component scopes, not an A/B speed claim. All output and pool charges must be zero at close.
`--legacy-dictionaries` preserves the historical first-23-columns-only diagnostic.
`--profile-dir="$TMPDIR/profiles"` records 500-us Node CPU profiles around only the measured
fresh loop, after fixture loading, warmup and GC. Returned mode refuses profiling because its
return handovers are excluded from component timers. Profiled samples remain separate from unprofiled
CPU comparisons. Each comparison retains five alternating fresh-process rounds per variant. Scratch comes from `os.tmpdir()`, honoring the
caller's `TMPDIR`; explicit profile and heap-snapshot output paths are caller-selected and do
not require a home cache directory.

- One owner per database holds the store's fence: a dedicated owner worker started by a page, or
  a dedicated worker hosting in place. Every other context is a thin client over a MessagePort
  brokered by a SharedWorker; the owner tab's own client uses a direct channel.
- The broker ships as `owner/entries/broker.ts` (`installBroker`, for the app's SharedWorker
  module). A context with no broker (`openBroker: null`) reaches only an owner it starts itself:
  it waits for a host lock someone else holds at most `NO_BROKER_HOST_WAIT_MS` (6 s, twice the
  step-down bound, so a stepping-down owner still hands over), then fails with
  `OwnerUnreachableError` naming the missing broker. The bound covers only that wait, never its
  own owner's startup after the grant.
- A `queryOnly` statement (`query()`, `cursor()`) changes no data: the owner refuses every plan
  but a query before execution and its `nextval()` with 25006 when it runs, as PostgreSQL does in
  a read-only transaction. (The native executor has no sequence kernels yet: `nextval()` and
  `currval()` in any SELECT refuse with 0A000 at prepare, so the guard is reached only by the
  stand-ins today.) Outside any transaction it is therefore also never control or a write, and a
  client that gives up on its lost reply reports effect `none` and tells the caller to discard
  rows it already returned. Inside a transaction a read stays `unknown`: its error fails the
  transaction and its first success fixes the snapshot (protocol 12, shared with #84b).
- Startup: fence → store session → extent space → write path (one log scan and replay) → spill
  sweep → ready.
- Election is the host lock `minnow:<db>:host`, requested only by an eligible context that
  currently needs an owner, so idle pages keep bfcache and a dead host is replaced by the first
  waiter.
- A client holds its liveness lock only while it has pins or `live` requests (plus 1 s of idle
  hysteresis). The owner watches it only then; a grant ends the client's connection.
- On `hidden` the owner flushes pending relaxed commits (mobile steps down instead). Deliberate
  shutdown on `freeze`, `pagehide`, replacement or close stops new work, waits up to 500 ms for
  active work (including disconnected clients), engine close and the factory's `closeSession`
  adapter to `StoreSession.close()`, then awaits its `closeFence` adapter to
  `lease.release()` before terminating the worker. Lease release drains storage for up to 500 ms,
  then aborts remaining IndexedDB transactions and waits up to 1 s for their end. The page's
  fallback termination bound is 3 s, including owner drain and scheduling margin. A release
  failure (including `ReleaseUnsettledError`) or an owner drain timeout is logged and reported
  to pending calls as `SessionLostError` with effect `unknown`, with a reload suggestion.
  A stolen fence still forces immediate shutdown. Similarly, if this page hosts an owner worker
  that fails `SILENT_PROBES_LIMIT` consecutive silence probes, the connector terminates the worker
  immediately without step-down and releases its host lock so another owner can be elected. The
  browser may take seconds to end a busy worker and free its locks (WebKit took over 3 s), so the
  page also announces the termination (`terminated` on the BroadcastChannel), and every tab's
  give-up (`unresponsiveAfterMs`) counts from it instead of from the start of the silence.
  Abrupt page destruction may prevent graceful shutdown; the storage backend's serialized chain
  remains the defense against that kill.
- Every request has a per-client `seq` (the ledger sequence) and exactly one terminal reply.
  Cancellation is acknowledged by that reply; the write path's `commit()` call is the point of no
  return.
- Only commits are exactly-once. Statements that change an open transaction keep a
  session-scoped outcome, so a duplicate never runs twice; everything else, standalone
  `nextval` included, is at-least-once.
- A transaction idle for `transactionIdleTimeoutMs` (30 s) is rolled back; the session then fails
  with `TransactionIdleTimeoutError` until the client ends it.
- Sessions follow PostgreSQL: any error inside a transaction aborts it (25P02 until it ends);
  savepoints are an ordered stack (a newer one shadows an older one of the same name; read-only
  transactions may use them; ROLLBACK TO restores the transaction's counts). Statements plan
  against the session's catalog, a transaction's own DDL included; plans of uncommitted schema
  stay private to the session.
- A hello whose generation is not newer than one already seen from the client is refused
  (`staleGeneration`). A hello read while the owner steps down is refused (`steppingDown`, or
  `superseded`); a connection the owner ends before reading its hello gets only `stepDown`, and
  the client refuses its own handshake the same way. A retried write whose RETURNING rows are lost fails with
  `CommittedWithoutResultError`, never an empty result, during a snapshot restore too; a retried
  write without RETURNING is answered with its original counts.
- Result frames are the executor's payloads, pulled and transferred without a copy, and charged
  until the client releases them. Dictionaries are per stream, sent as frame-level deltas.
- An ordinary message whose buffers total less than `TRANSFER_MIN_BYTES` (1 KiB) is cloned, not
  transferred: below it a copy is cheaper than detaching the buffers (R22.1; the latency lane
  measures the crossover per engine). Releases ride on the client's next request, or go alone
  after `RELEASE_DELAY_MS` (10 ms) or once half the result window is unreleased (R22.2).
- A session with an open transaction belongs to its connection generation. After a reconnect
  every request on it fails with `SessionLostError` in the client, unsent, until the client ends
  the session (ROLLBACK); nothing meant for the lost transaction runs as autocommit. A COMMIT in
  flight at the loss is resent and answered from the ledger, prepared or not.
- What a request does to its transaction comes from authority: the owner's front end for a
  prepared statement (`Prepared.statementKind`), and for SQL text a classifier that follows the
  front end's lexer (`classifyStatementText`, tested against `compileStatement`); multi-statement
  text is `unknown`. A request that may open, end or change a transaction is never resendable.
- After a reconnect every sent, unanswered request goes back unchanged, in send order, and the
  new owner's ledger resolves it: a recorded outcome is delivered; a retry it has no outcome for
  is refused, never run, with `SessionLostError.effect` `none` for a BEGIN, COMMIT or ROLLBACK
  (a commit records its outcome atomically with its effect) and `unknown` otherwise. During a
  snapshot restore every such retry, BEGIN, COMMIT and ROLLBACK included, is `unknown`: its first
  send may still be in flight. A resend cancelled while it waits behind its session (by a
  restore's drain or by its caller) gets its saved outcome or effect `unknown`, never
  `CancelledError`: its first send may have taken effect. A restore or a cancel asks the ledger
  first, whatever the request's `retry` flag says: a request delivered twice is answered with its
  saved outcome while the ledger holds it, and waits for its first send while that still runs. A
  transaction's statement outcomes are dropped when its connection generation ends, which a
  restore's drain does: a statement delivered again without `retry` after that is not recognized
  as a duplicate. The client itself decides only "never
  sent" (`none`) and a cursor whose frames it already handed out, which it does not resend because
  its rows cannot be replayed: `none` for a read proven to run outside any transaction (discard
  its rows), `unknown` when its effect depends on a transaction. A session open at the loss, or with a BEGIN or
  unknown request unanswered, refuses new requests until the owner confirms a ROLLBACK.
- `close()` settles everything it interrupts: requests and cursors fail with
  `ClientClosedError`, and so does a `start()` still electing, discovering or waiting for its
  owner to be ready.
- A warm cross-tab key read has a synchronous owner path and one message each way: targets
  ≤ 0.25 ms Chromium, ≤ 0.4 ms Firefox, ≤ 0.6 ms WebKit; p95 ≤ 5 ms beside analytics.
- Another protocol version is refused; a newer build supersedes older tabs, which reload.
- The owner worker (`host.ts`) takes the fence, opens the engine, then steals the host lock
  from the page that won the election, so any death of the owner frees it. After every startup
  await it checks the fence; a stolen fence tears everything down before anything is served. The broker hands out
  a registration only while its recorded lock holder still holds the host lock. Clients watch the
  host lock while requests are in flight, and the owner watches a client's liveness lock while it
  holds that client's pins or live requests; both watches stop only after 1 s idle, so a request
  loop pays no lock call per request. The client re-announces its liveness lock on every new
  connection. The handshake is watched (an owner dying mid-handshake frees the host lock) and
  bounded (`HANDSHAKE_TIMEOUT_MS`, 5 s); either way the connector starts over. The broker holds a
  client's port only until the next registration of a database it asked about.
- The broker can be replaced under its ports: WebKit 26.6 restarts a SharedWorker on a
  cross-origin-isolated page when the page that created it closes, with empty state, the other
  pages' ports reattached, and messages sent during the switch dropped
  (`owner/webkit-sharedworker.md`). So every broker request is bounded: it waits
  `BROKER_REQUEST_TIMEOUT_MS` (1 s), doubling, first on the same port and then on fresh ones, and
  past `BROKER_REQUEST_BOUND_MS` (15 s) it fails with `OwnerUnreachableError` and the connector
  becomes `unreachable` instead of staying `connecting`. The same 15 s budget bounds the whole
  discovery attempt, including repeated `noOwner` or `unreachable` answers, refused or
  unanswered handshakes and queued election (waiting for a host lock another context holds).
  While this context starts its own owner, from the host-lock grant until connected or failed, that
  clock pauses and the owner must report progress (`minnow:progress`) at least every 15 s: each
  startup phase as it begins (worker started, acquiring storage, opening the database, taking
  the host lock), and within a phase each report of forward progress (task.ts `onProgress`:
  every yield that resumes long work, and each log frame recovery replays). Waiting (for memory, or storage that never answers) reports nothing, so an owner
  that reports none for 15 s, or never reports ready, is stepped down. The clock stays paused
  until the page has connected to its own owner. A failed startup counts its whole time against
  the 15 s, so a startup that fails the same way each time (0.x data, a corrupt store) ends the
  attempt at the bound with `OwnerUnreachableError` naming its cause, instead of being retried.
  Within a phase the worker posts progress at most every tenth of the page's bound (the connector
  sends `progressBoundMs` with the settings), at most once a second. Startup is CPU-bound and
  recovery grows with the log, so a wall-clock bound failed single-tab opens on a loaded machine
  (OPFS_OWNER_OPEN_UNREACHABLE) and would fail a large recovery. One step that cannot report
  and takes longer than 15 s (the worker script starting to run) still fails. Broker or worker
  construction failures also arm the SQL grace and release the pending election. Replies never
  restart this budget. The next request, a broker that announces
  itself, or an owner announcement starts it again. Each broker instance has a random id it
  announces on every port: the client sends its unanswered requests again to it, and an owner
  registers again on a new id, but only while it still holds both its locks. Registration is
  confirmed by an acknowledgement naming that instance and owner. Unacknowledged registrations
  retry at 1, 2, 4 and 8 s, checking both locks and the stopped state each time, and fail at 15 s.
  A terminal failure is exposed in `OwnerHost.registration.error` and `minnow:failed`; the owner
  steps down instead of holding the database while undiscoverable. Repeated announcements of the
  same instance never restart the budget. An older broker without acknowledgements also reaches
  this explicit failure; reload its contexts to replace it. A connect request id is deduplicated
  within one instance's 1,024-entry cache; restart or eviction can create another connection,
  while SQL commit identity remains protected by the ledger.
- Requests issued before the first connection, or during its handshake, are sent on that
  connection once and in issue order: one queue and one sender (`ProtocolClient` `#outbox`,
  `#pump`) post every request in issue order once the connection's welcome came and the requests
  issued before it were queued, also those issued while another is being posted and across a
  reconnect. Only a request that was sent on the old connection can lose its session. After the
  first `unreachable` status, `unresponsiveAfterMs` (10 s by default) bounds waiting requests
  (when silence probing already proved the sole held owner hung, elapsed silence is deducted so
  hung-owner recovery does not stack another full 10 s grace window): sent classified mutations —
  including any `execute()` statement (`queryOnly: false`) — reject with `OutcomeUnknownError` and
  keep their wire seq unresolved for late terminal collection; `OwnerUnreachableError` reports
  effect `none` for a never-sent request and for a sent `queryOnly` read proven to run outside any
  transaction (a `query()` or `cursor()` issued while session 0 was known idle; rows it already
  returned are incomplete), and `unknown` for any other unanswered sent non-mutation request,
  including a read whose effect depends on a transaction. A sent BEGIN or unknown statement keeps
  its session
  lost until an explicit end. After the deadline, new requests fail immediately with `none` and
  trigger another connection attempt. A successful connection clears the deadline; closing cancels it.
  A continuously disconnected request therefore waits at most 15 s plus 10 s at defaults,
  conditional on event-loop execution. Retries do not renew the latter deadline. This is a
  connection-availability bound, not a timeout on connected SQL execution.
  Supersession by a newer protocol fails pending SQL immediately with the same effect rule;
  a reload prompt never stands in for completing those calls.
  Closing cancels the underlying discovery work, including skew discovery's timer and
  BroadcastChannel, synchronously; it does not merely reject the promise waiting on it.
- A client learns that its owner was replaced even while idle: a new owner announces itself on
  the database's BroadcastChannel (`{t: "owner", ownerId, epoch}`, the fence epoch, strictly
  increasing). An announcement is a hint: a client acts only on an epoch above its owner's, and
  only after the host lock shows its owner no longer holds it; then it reconnects and resends.
  A stale, repeated or forged one changes nothing. Rediscovery that finds the same live owner
  resumes the connection instead of starting a generation (which would roll its transactions
  back). Without a usable BroadcastChannel (absent, or a constructor that throws) there are no
  announcements, only the backstop. Without it, an idle client kept its dead owner's port
  (a port does not report its other end's death) and its next request waited forever.
- The backstop is a silence deadline, `SILENCE_DEADLINE_MS` = 2.5 s (2.5 × `ALIVE_INTERVAL_MS`):
  a client with requests in flight that hears nothing for that long probes its connection with
  `ping`, which the owner answers with `alive` at once from its message handler (it runs between
  a statement's yields). Answered: the owner is alive and only slow, and the count restarts, so a
  false alarm costs one message, not a reconnect (which would end the client's open
  transactions). Unanswered: the client compares the host lock's holder with its owner's
  (`Welcome.lockHolder`). Another or none: it reconnects and resends; reads stay at-least-once
  and writes go through the ledger, as on any reconnect. Hidden holders: it rediscovers, and the
  same owner resumes. The same holder: it waits. Each probe waits up to 1 s for its answer;
  per-round wait doubles (`× 1, 2, 4`) only below `MAX_SILENCE_BACKOFF_MS` (2.5 s), so at
  production defaults every round waits 2.5 s from when the last probe went unanswered (no
  doubling at defaults). After `SILENT_PROBES_LIMIT` (3) unanswered probes the connection is dead.
  At the production deadline: a ping at 2.5 s, unanswered at 3.5 s; a ping at 6.0 s, unanswered at
  7.0 s; a ping at 9.5 s, and the connection is replaced at 10.5 s.
  That is about 10.5 s plus scheduling, lock-query and broker delays (about 13–14 s total with
  the 3 s dead-owner handshake probe; longer when the owner's page terminated it, see above), while the client gets
  execution time. The connection is dead whatever the lock or the broker says: a live owner is
  not a live connection, so the client opens a new generation and resolves through the ledger.
  Before this (B5-p2d review 2, D2), a resume left the deadline expired and rediscovery ran with
  zero delay: 68 broker connections in 2.8 s, the request never answered. Measured `alive` gaps
  (headless Playwright, visible tabs; no engine here can hide a tab): Chromium and Firefox about
  1.0 s, at most 1.04 s; WebKit sends none while the owner runs a long statement, which the probe
  covers. The owner also sends an overdue `alive` whenever it handles a message or posts a
  frame, not only from its timer: in WebKit a worker whose work yields through message tasks runs
  no timers at all until it stops (a strict commit beside a long statement waited 1.8 s for its
  flush timer), which the executor's yield (exec/pipeline.ts `yieldTask`) must fix.
- `freeze` (on the document) and `pagehide` start the bounded step-down without asking the page
  for its context: Firefox can abandon a closing page's handler midway, and the `hidden` that
  follows must then find no live owner to flush.
- Statements go through real lowering (`lower/`, B6). The owner's LRU cache is bounded by
  both bytes (4 MiB by default, `planCacheBytes`) and entries (512, `planCacheSize`); zero in
  either limit disables retention. Keys, templates, raw plans and markers are charged to the
  governor using object/string/bigint/backing-buffer sizes, and registered for cache-first
  reclaim. Every hit refreshes recency, including marker and raw fallback hits. Eviction and
  engine close release charges; close also unregisters, even if the write path fails to close.
  Oversized or refused entries still execute, without retention. The cache stores `lowerParameterized` templates or `NotParameterizable`
  markers under normalized keys, including catalog version and client parameter types when
  supplied. A marker falls back to `lower(text)`, cached under that exact text only: constants
  never leak between family members. Each execution binds its own lifted literals after client
  parameters with `bindParameterized`. Warm prepared, parameterized and eligible literal reads
  neither lower nor prepare again, even when distinct literal texts exceed the cache capacity.
  Plans with no statistics basis skip drift checks. Uncommitted schemas retain session-private,
  full-text plans with the same byte/entry bounds and governor accounting, cleared at transaction
  end or rollback-to and unregistered on session/engine close; they never populate the shared cache.
- Table rules (CHECK, generated columns, defaults) are compiled per catalog identity, never per
  (table id, version) (`owner/rule-cache.ts`): the committed catalog's in one bounded (512 entries)
  cache that drops older committed catalogs' entries and closes with the engine; a transaction's
  own schema in a session cache dropped on ROLLBACK and ROLLBACK TO. Both are the governor's
  evictable caches (`registerCache`): charged at a size walked from the expressions, and evicted,
  oldest unused across caches, before growth is refused or an operator spills.
- SQL `BEGIN` / `START TRANSACTION` and `SET TRANSACTION` apply lowering's typed modes.
  READ ONLY starts with no writer slot and no snapshot: its first statement that needs one pins
  it, as PostgreSQL takes the transaction snapshot "as of the start of the first
  non-transaction-control statement" (Transaction Isolation, 13.2). Planning never takes it
  (`ComposedSession.plan` is pure: an explain, the read bypass's classification, a request the
  ledger refuses plan without effect); a statement takes it when it runs. One that lowers decides
  by its planned kind (`#guard`): a query or data statement, as PostgreSQL's
  `analyze_requires_snapshot`, and a schema change, which PostgreSQL's utility statements take
  when they run (`PlannedStmtRequiresSnapshot`, utility.c); transaction control, SET, RESET and
  SHOW take none. One that fails to lower, once admitted (`EngineSession.statementFailed`), counts
  as raw-parsed: the front end reads a subset of PostgreSQL's grammar, so its failure says
  nothing about PostgreSQL's raw parse. Its first words decide (lower/snapshot-rule.ts, after
  whitespace, leading semicolons, nested block comments and `--` comments ending at `\n` or
  `\r`; keywords fold ASCII letters only): every statement takes it but those
  `PlannedStmtRequiresSnapshot` refuses (BEGIN, START, COMMIT, END, ROLLBACK, ABORT, SAVEPOINT,
  RELEASE, PREPARE TRANSACTION, LOCK, SET, RESET, SHOW, FETCH, MOVE, LISTEN, NOTIFY, UNLISTEN,
  CHECKPOINT); PREPARE is decided by its third token, as gram.y does (`PREPARE TRANSACTION
'gid'` against a statement named `transaction`). So a statement that fails analysis has
  taken it, and with it the isolation level (25001 after). A raw syntax error, or several
  statements in one request, takes it too unless its first word takes none, where PostgreSQL's
  takes none (divergence `syntax-error-snapshot`). A prepare request takes it where PostgreSQL's
  extended-protocol Parse does (`EngineSession.prepared`, `analyze_requires_snapshot`): lowered,
  for a query, a data change but TRUNCATE (a utility statement) and CREATE TABLE AS in every form
  (its command tag, SELECT; with or without data, whether or not IF NOT EXISTS finds the table);
  failed, by its first tokens (lower/snapshot-rule.ts `failedPrepareTakesSnapshot`: SELECT, WITH,
  VALUES, TABLE, `(`, INSERT, UPDATE, DELETE, MERGE, EXPLAIN, DECLARE, CALL, and CREATE [TEMP |
  UNLOGGED] TABLE with an AS outside every parenthesis, or CREATE MATERIALIZED VIEW). A failed
  prepare leaves the transaction open where PostgreSQL's aborts it (divergence
  `failed-prepare-keeps-transaction`). A live sweep pins each of its cohort's sessions before it
  plans (`EngineSession.pinSnapshot`), so the cohort reads one committed state and each plan
  runs at its snapshot's catalog.
  testing/snapshot-corpus-pglite.test.ts compares the decision with PostgreSQL's through the 25001
  probe, run and prepared, for every statement of a seeded corpus (the SQLLogicTest profile, the feature matrix, the
  docs and console SQL, the simulator's statements, PostgreSQL's forms, the review forms, and
  mutations of them that keep the original spacing). A write it refuses takes it too (`#guard`).
  A row committed between BEGIN and that statement is seen; BEGIN, SAVEPOINT, RELEASE, ROLLBACK
  TO, SET TRANSACTION and SHOW take none. Switching to READ
  ONLY pins at the switch only once a statement ran (the writer turn kept anything from
  committing since). The statement clock (`now()`) stays the transaction's start, BEGIN, as in
  PostgreSQL. Switching to it after writes
  keeps the transaction and commits those earlier writes; subsequent writes fail with 25006.
  Sequence mutation is checked at `SequenceAccess.next` / `set`, when execution reaches it:
  currval and unexecuted conditional calls remain allowed. SQL lastval() is still refused
  by the pinned lowerer (42883); it is outside this effect campaign.
- SET follows PostgreSQL's per-attribute restrictions (verified against PGlite). READ ONLY
  remains allowed after data work; READ WRITE is a no-op when already read-write, but switching
  from read-only is forbidden after a snapshot or within a savepoint. An unchanged isolation
  level remains allowed; changing it, or setting either deferrability value, is forbidden after
  a snapshot or within a savepoint (25001). Query/data attempts, including refused writes and
  synchronous point reads, take that boundary; SHOW does not. ROLLBACK TO restores modes and
  prior writes without resetting the snapshot boundary; RELEASE keeps subsequent modes.
  Modes reset at transaction end. SHOW transaction_isolation reports the selected level per
  session; the default is repeatable read. Every accepted isolation level uses the engine's
  snapshot level (lowering refuses SERIALIZABLE); DEFERRABLE has no execution effect.
  SET outside a transaction changes nothing; the wire has no PostgreSQL warning notices.
- READ ONLY refuses effective row locks (25006) before normal, cached or synchronous
  execution. The required public `rowLocking` metadata supplies effective intent after view
  and CTE expansion, including a locking CTE referenced only by an unused CTE. An outer lock
  on a CTE reference does not propagate into its body; a truly unused locking CTE contributes
  no intent. The generated PG campaign covers these controls and cache hits.
- BEGIN, START TRANSACTION and SET consume the public `modeItems` list in written order,
  retaining duplicates and validating every instruction before applying resources. Inside a
  savepoint starting READ WRITE, READ WRITE then READ ONLY succeeds but READ ONLY then READ
  WRITE fails (25001). When already READ ONLY, both orders fail. Both SQL metadata campaigns
  in `testing/owner-lowering-metadata.test.ts` are active; the former R21 pending entries are
  resolved. They retain their committed seed keys for replay.
- The hidden-flush browser control terminates the worker before closing its tab. An ordinary
  page close can flush through visibility or graceful step-down, so it cannot require data loss.
- Tests: in process (`testing/owner-*.test.ts`, the election ones on in-memory Web Locks) and
  across real tabs in Chromium, Firefox and WebKit (`npm run test:browser:next-owner`), over real
  lowering and the stand-in executor and write path persisted in OPFS (IndexedDB where workers
  have no OPFS). The browser run includes the cross-tab point-read latency lane: it reports its ratio to
  a bare round trip to the broker in the same run, and enforces R6's absolute targets with
  `MINNOW_PERF_LANE=1`, judged on the nightly browser-performance workflow (job `owner`) and on a
  quiet local run (R22.3).
- `MINNOW_OWNER_SCHEDULING_BENCH=1` enables `next-owner-scheduling.spec.ts`: five rotating
  rounds of fixed CPU work compare the latency fixture's fresh-channel yield with the production
  scheduler, then 4/1/0.5 ms quanta. Each completes the same kernel and checksum, reporting both
  echo latency and work completion time. This single-page experiment isolates task-source
  scheduling; it neither changes the production quantum nor establishes cross-tab R6 acceptance.
  Prepared point reads reuse the server's prepared handle and bypass plan-cache lookup, so the
  cache-hit cost is not on the timed path of the warm browser sample.
- Owner-side cost of a warm prepared point read (p50, Node, `testing/owner-point-read.bench.test.ts`):
  the server alone ~3 µs; the owner's share in the full composition (server, admission, frames) ~15 µs, gated at 50 µs. The stand-in executor's key lookup scans the table
  (~100 µs at 1,000 rows); this protocol benchmark still explicitly injects stand-ins. It does
  not measure the real executor, whose index lookup plans remain unsupported, so real warm-PK
  latency is not established by those numbers.

- A native command root's registry directory (`owner/registry-directory.ts`) keeps
  `REGISTRY_DIRECTORY_LEAVES` (16) record blocks resident and spills the rest behind a 29-level
  radix directory. Its charge, `REGISTRY_DIRECTORY_BYTES`, is derived from that count
  (`exec/row-image-layout.ts`: bytes plus one object header per retained object). Eight leaves
  thrashed under a trigger body's per-row working set (9.6 misses per updated row); 16 miss about
  3.9, about half of them re-reads of evicted blocks. `testing/registry-directory-work.test.ts`
  bounds the misses, re-reads, page reads and appends per row.

### IR (`ir/`)

- Fully typed, positional and plain data. It is bound once, with parameter slots.
- Late materialization uses `scan.emitLocator` and `fetch`, executed through the `RowFetcher`
  contract (`exec/fetch.ts`): an explicit, enforced output capacity, charged and bounded staging,
  and partial completion that may reread pages.
- `apply` memoizes only when evaluation multiplicity is unobservable.
- `JoinRel.keySlots` names slots a join fills with its build keys. They may hold NULL ("not
  filtered"), so a reader must keep every row then; `testing/ir-check.ts` checks that the join is
  their only producer and that only its probe side reads them.
- `rules.ts` is a table's CHECK, generated and default expressions in IR form: lowering builds
  them, the executor compiles them (`compileTableRules`).

### Lowering (`lower/`)

- `Lowerer.lower(text, context)` runs the whole front end (parse, catalog passes over access/'s
  `CatalogView`, shape passes), types every expression, and returns a `LoweredStatement`: a plan
  with result descriptors, read and write sets and its statistics basis; a catalog change; or a
  transaction or utility command. `lowerer.ts` lists the front-end passes that are kept and the
  code that lowering replaces.
- CTAS data-clause candidate matching uses an anchored prefix, a backward whitespace scan
  and one bounded AS search. It preserves qualified/quoted names, optional column lists and
  comment spellings without duplicating identifier grammar. Small generated valid headers
  match the former regex's clause decision. The parsed statement must then be CTAS:
  PostgreSQL's 42601 is the oracle for ordinary CREATE TABLE false positives with AS inside
  names, literals or comments. The former unbounded lookbehind was quadratic on Node 22 even
  for unrelated SELECT statements. The generated inactive-envelope campaign keeps its original
  seeds, six histories per seed and million-byte literals; a parent process gives the whole
  campaign a 90-second deadline that also catches synchronous stalls, including child startup.
  The child retains the original 60-second per-test limits and Reach checks; the parent allows
  120 seconds to report and clean up. It runs the invoking Node executable with owned temporary
  files under `os.tmpdir()`.
- Pure and synchronous; the owner caches by (text, catalog version, `parameterTypes` when sent)
  and re-lowers when `statisticsDrifted` says the data moved. A plan whose shape no statistics
  decided (a unique-key lookup, a lone scan) has an empty `basis`, so its hit skips the check.
- Literal auto-parameterization (`parameterize.ts`): `parameterize(text)` lifts each integer or
  plain string literal that is the whole operand of `=` into a trailing placeholder and returns
  the cache key texts differing only in those values share (a text scan, ~4 µs).
  `lowerParameterized` gives a lifted slot exactly the type lowering gives its literal alone and
  accepts the rewrite only where each slot is an `=` operand of the same type or an index key.
  It returns a `ParameterizedPlan` (run with `bindParameterized`, which refuses another key's
  text) or a `NotParameterizable` marker. Cache rule: cache the result under the key; on a marker
  lower each text itself and cache that plan under the text, never under the key. A literal
  point-read loop over 10,000 keys lowers once.
- Every failure is a `PlanningError` with PostgreSQL's SQLSTATE (42601 syntax, 42P01 relation,
  42703 column, 42883 function or operator, 42704 type, …) or an `UnsupportedPlanError` (0A000).
  Comparing types without a comparison operator is 42883 "operator does not exist: integer =
  boolean" in every comparison form (`comparisonType`); mismatched UNION columns and CASE
  results are 42804, as in PostgreSQL. An IN list of constants only (no item reads a column) is one
  `= ANY` over their and the left side's common type, without a length or scale
  (`listCommonType`); a list whose items have no common type compares each with the left side on
  its own, by its own operator, OR-ed (AND-ed with `<>` for NOT IN) in list order, as
  PostgreSQL's `transformAExprIn` does. A list that holds a column is compared in one common type
  (main's rule): PostgreSQL compares such an item on its own, a known divergence
  (testing/divergences.ts `in-list-over-columns`; the follow-up classifies references from
  next/'s own scope analysis), except under an untyped NULL, which each item is compared with on
  its own. A quoted constant is converted while the statement is lowered, by the executor's own
  kernel (`inputCast`, lower/coerce.ts), so a malformed one fails with its type's class 22 error
  even where no row reaches it; a DEFAULT's length or range is checked only when it is used. A
  column whose collations conflict is undetermined, not an error: 42P22 for sorting or comparing
  it is raised after every other error of the statement (`withUndeterminedCollations`).
  NULLIF coerces both arguments to their common type before
  either settles, so an untyped `$n` takes it. Common types (`matchTypes`) treat an untyped `$n` lowered
  before its type was deduced as unknown, enums as category E and json beside jsonb as
  unconvertible (42846); an untyped `$n` coerced to another type than the one deduced since is
  42P08, even where a cast exists; one compared with CHAR is CHAR (bpchar has its own
  operators). Set operations keep a member's untyped `$n` unknown until
  their columns are matched, and name themselves as PostgreSQL does (VALUES; UNION, INTERSECT,
  EXCEPT without ALL; COALESCE, GREATEST, LEAST in upper case). Three rewrites of the shared
  front end are recorded in a side table, never on the AST (engine/json-call-sources.ts):
  `x IS [NOT] TRUE|FALSE` (written as IS [NOT] DISTINCT FROM a boolean) keeps PostgreSQL's
  42804 "argument of IS TRUE must be type boolean"; `x = ANY | <> ALL (ARRAY[...])` (written as
  an IN / NOT IN list) keeps the array's common-type 42804 and is one comparison, never per item;
  and the 0.x negation pass's `NOT (x op y)` → `x op' y` marks the condition and its left operand
  `negated` (the marks are numbers, `RewriteForm`: they ship in the size-capped 0.x bundle). Lowering (`lowerPredicate`) lowers the rewritten form; only when it fails does it
  lower the written operator (`WRITTEN`) over the same, current operands, from the parameter
  types as they were, for PostgreSQL's error naming it. A statement that succeeds pays nothing. LIKE, ILIKE and SIMILAR TO over a non-text operand are 42883 (`~~`, `~~*`,
  `~`); json has no comparison operator (42883 at lowering). Divergences
  `simple-case-untyped-test` and `json-to-jsonb-implicit-cast` (testing/divergences.ts). Front-end
  errors are translated by message (`frontEndError`), keeping the parse position and the
  original as `cause`. The messages it depends on are pinned (`testing/front-end-states.test.ts`:
  a snapshot of every mapped front-end message, and per pattern a PGlite-checked statement).
  HAVING names resolve before the grouping check, as in PostgreSQL: an unknown qualifier is
  42P01, an unknown column 42703, an ambiguous one 42702 (`lower/frontend.ts`). A negative frame
  offset is 22013 and a NULL one 22004.
- Transaction modes come from the parser's AST in written order; `modes` holds what applies (the
  last of each kind). `BEGIN READ ONLY` lowers with `readOnly: true` (R11.2); `SET TRANSACTION …`
  lowers to `transactionControl` action `setTransaction` with its `modes`, for the owner to apply.
  SERIALIZABLE and SET SESSION CHARACTERISTICS are refused (0A000).
- Declared numeric widths and VARCHAR(n) / CHAR(n) widths come from the parser only under
  `compileWithDeclaredTypes` (engine/query.ts), so the current engine compiles exactly what it
  did (C5, R17.4).
- Types follow PostgreSQL: integer constants are int4 → int8 → numeric by magnitude, string
  constants and placeholders take the type of their context, overloads resolve against
  `ir/functions.ts` with implicit casts, and values written to a column get assignment casts.
- A unique key fixed by `=` constants (or one `IN` list) becomes `keyLookup`: a point read. A
  constant that cannot be a key of the column's type keeps the scan.
- int8 renders `bigint` only when an operand does (R17.1); SUM(int8) is `decimal(null, 0)`
  rendered `bigint` (R17.2).
- Aggregates are typed by `ir/functions.ts` `AGGREGATES` (R19), the table the plan checker
  reads too: PostgreSQL's overloads, with an argument cast implicitly to the one overload it
  reaches (`sum(time)` is `sum(interval)`), and no `min` / `max` over bool, json, jsonb or uuid
  (42883). AVG of integers returns NUMERIC; AVG of floats returns double precision.
- Joins are ordered by cost (`from.ts`): every left-deep connected order up to 8 relations,
  greedy above, with the smaller estimate as the hash build side. Outer, semi and anti joins keep
  their place; a WHERE conjunct over one source is pushed into it unless an outer join
  null-supplies it.
- Conditions move toward the tables after the tree is built (`filter-pushdown.ts`): below a window
  when they read only partition columns, below GROUP BY when they read only its keys, below
  DISTINCT and set operations, and onto the preserved input of a join. `=` and IN constants also
  cross equality join keys, so a LATERAL or per-row subquery for a few outer rows reads only their
  inner rows. A condition that reaches a scan chooses the access path again. Only conditions that
  cannot fail, are not volatile and treat equal values alike move.
- A range on an ordered index under byte-order collation becomes `indexRange` when it reads at
  most 5% of the table by the estimate (`access-path.ts`), else a scan with a filter.
- Subqueries: the decorrelator rewrites correlated IN / EXISTS / scalar / quantified subqueries
  into joins first. What reaches lowering as a subquery: `x [NOT] IN (simple subquery)` is a mark
  join (the subquery's WHERE in `filter`, R20.5); anything else correlated is an `apply` with
  correlated values in parameter slots (rare from SQL); uncorrelated scalar and EXISTS subqueries
  where no join can attach are init plans, run lazily on the first read of their slot (R24.1).
  LATERAL sources become joins there too. An equality correlation adds its inner columns to the
  subquery's grouping or ranking. Any other (`q.at <= t.at`), and an aggregate without GROUP BY
  that has HAVING or LIMIT, joins the subquery's rows with the distinct outer values it reads and
  groups or ranks per value (`engine/lateral-probes.ts`). Values that are equal but print apart
  (`1.0`, `1.00`) are told apart where the subquery shows them (`lower/column-spelling.ts`).
  Refused with 0A000: volatile functions, FULL JOIN and recursive queries inside the subquery, and
  subqueries over the rows of an aggregate.
  The front end refuses correlated subqueries in HAVING, in grouped or nested select lists, and
  with GROUP BY / HAVING inside them (INVENTORY.md "Still needed" 4). Typed preparation
  supports multiple FULL joins, FULL joins under windows, and NATURAL FULL JOIN; the shipped
  executor retains its separate sole-FULL-join rewrite and NATURAL FULL refusal.
- Repeated subplans (`shared-rows.ts`, last): a CTE, view or subquery is lowered once per use. Where
  uses need the same aggregation, DISTINCT or window (one with an order or partitions), each keeps
  its own operator with a `shared` mark, and `PhysicalPlan.sharedPlans` has one plan that computes
  the rows of all. Aggregations over the same input and groups share even if each use reads other aggregates: the plan computes
  every one. Not shared: a use that a pushed filter narrowed, volatile functions, slots an `apply`
  or a join binds, aggregates whose values grow (STRING_AGG, ARRAY_AGG, JSON), and plans that read
  fewer than 1,000 rows.
  At execution (`exec/shared-rows.ts`) the first operator to run computes the plan and the rows are
  kept for all, in at most a sixteenth of the cap for one statement. A window over a whole table
  that statistics say takes more (`leastBytes`) is not tried. Keeping is optional: it never
  waits for memory, the rows go when anyone needs the room and nobody reads them, and an error in
  the plan ends it. Then every operator runs its own copy, which raises that error if it gets there.
- CTEs that call a volatile function (`shared-ctes.ts`) are computed once because their rows must
  agree, not to save time. The parser gives every reference the same `SharedCte`; the optimizer sees
  a table it knows nothing about, so nothing moves into the CTE and no column leaves it. The query is
  lowered once, each reference is a `cteScan`, and `placeCtes` puts the query in its place at the end:
  nowhere if nothing reads it, instead of the leaf if one operator reads it once, else in
  `PhysicalPlan.ctePlans`. Views and subqueries are not CTEs: each use of a view has its own, also of
  the CTEs inside it. The front end refuses a volatile CTE that reads an outer row (0A000).
  At execution (`exec/cte-rows.ts`) the first `cteScan` to run has the whole CTE computed. The rows are
  kept until the statement ends, in memory up to a sixteenth of the cap and past that on scratch pages.
  They are never computed again: with no room to keep or to read them the statement fails with 53200,
  and so does a restart after a sequence gave a number. The sequence blocks an init plan or a CTE
  reserved are part of `requiresLsn` of the statement.
- Page first (`page-first.ts`, after the planner rewrites, before common subexpressions): a page of
  parents with values from correlated subqueries costs what the page costs.
  1. LIMIT / OFFSET, and an ORDER BY … LIMIT whose keys read the outer side only, move below
     projections and joins that give exactly one row per outer row: a LEFT JOIN onto at most one
     match per key (`atMostOneMatch`: a grouping, a unique index) or a single row, a mark join, and
     a join without a condition to an ungrouped aggregate. A filter, DISTINCT, aggregate, window or
     a sort key over the joined value stops it. Outer expressions that may raise stay below the
     OFFSET and the sort, where PostgreSQL also evaluates them.
  2. `page LEFT JOIN R` becomes `R RIGHT JOIN page`, whose key slots (`JoinRel.keySlots`) filter `R`:
     as a scan filter, or a lookup when an index starts with the key. The filter goes below a
     grouping or window partition by the key, below projections of it, and across the equality of an
     inner join; a LEFT JOIN on the way is turned around too (`jsonArrayFrom` inside
     `jsonArrayFrom`). The page rows carry their position, counted by the streaming
     `row_number() OVER ()` (`exec/row-ordinal.ts`), and one sort by it restores the order.

  3. A LEFT JOIN with several matches keeps the page above it, but reads the first `LIMIT + OFFSET`
     outer rows only, with the rows that tie with the last. The outer rows are numbered and the
     number is the last sort key, so pages of tied rows follow each other without a repeat (up to
     4,096 rows; SQL itself promises nothing there).
  4. A page over an inner join or a filter that reads the joined side is tried on some outer rows
     first (`PhysicalPlan.sharedPlans[].attempt`, `exec/shared-rows.ts`). When that gives the whole
     page it is the answer; when not, the plan runs in full. `testing/page-joins-pglite.test.ts`
     reaches each ending, against PostgreSQL.

  A returned row's scalar subquery still raises 21000. One that only a row skipped by OFFSET would
  raise is not raised, though PostgreSQL raises it. Volatile plans, writes, init plans and recursive
  steps are never rewritten, and a constant LIMIT over 4,096 keeps its joins as they were. The two
  extra sorts and the lookups raise such a plan's minimum memory by 4 to 25 MiB.
  `testing/page-first-pglite.test.ts` compares generated pages with PostgreSQL and bounds the rows
  the inner side reads.

- Set operations resolve each pair's column types as PostgreSQL does: an unknown-typed constant
  (NULL, a string literal) takes the other arm's type, and two unknowns are text. UNION ALL runs
  each arm in order into one consumer, holding no rows of its own when no arm can cut a producer
  phase; a stop (LIMIT) between arms ends it early, and each arm sees the consumer's remaining
  demand. When any arm contains a producer-phase expression (text concatenation, JSON expansion, a
  JSON aggregate, or a hybrid aggregate) — including ROLLUP, CUBE and GROUPING SETS lowered to a
  UNION ALL of grouped aggregates — `UnionAllOperator` (`exec/set.ts`) checkpoints completed arms
  and skips them across phase cuts so earlier arms are neither replayed nor lost in
  non-checkpointing parents. UNION, INTERSECT and EXCEPT without ALL run as a hash aggregation of
  their arms (exec/set-operations.ts), an order of magnitude faster per row. The ALL forms, and the
  cases that file names, share one hash-count operator (exec/except.ts) that counts every distinct
  row's copies on each side and emits PostgreSQL's count for the kind; its arms are phase parents,
  so expanding expressions run there. They compare rows, so json arms
  are refused with PostgreSQL's 42883 and blank-padded CHAR arms with 0A000.
- A FULL JOIN with no hash-joinable condition lowers, though PostgreSQL refuses it (0A000): an
  intended extension (R24.2), checked against PostgreSQL's LEFT JOIN UNION ALL anti-join rewrite.
- Integer and timestamp GENERATE_SERIES in FROM streams fixed prepaid batches with NULL/zero-step rules,
  task yields, cancellation and LIMIT demand. Numeric series remains a typed lowering refusal.
- **WITH RECURSIVE** (`exec/recursive.ts`, `lower/recursive.ts`, `engine/recursive-cte.ts`):
  - The recursive term is an ordinary plan over a `workTableScan`. When the work rows only pass
    projections, filters and joins they probe, one run of the term streams every level through it.
    Otherwise (DISTINCT, a window, a set operation, a correlated count) the term runs once per level
    (`QueryRuntime.repeat`), on leases of the shares the query reserved.
  - Lowering puts the work rows on the probe side of every inner join. A build side that does not
    read the work table is built once and kept for every level (`HashJoin.finishRound`). A build
    side that spilled is read from its scratch files again at every level.
  - A join whose keys an index covers names it (`ir.ts` `lookup`). While the keys are few, each batch
    of work rows builds only the rows the index has for them (`exec/join-lookup.ts`); the budget is
    the array lookup's, over the whole recursion. Past it the side is read once.
  - Two FIFO work tables (`exec/work-queue.ts`) hold any column types. A level that outgrows an
    eighth of the cap, or its grant, goes to scratch files. Level/input order is preserved,
    including float8 SUM order. No depth or row cap is imposed.
  - UNION keeps the rows it has seen in GROUP BY's hash table (`exec/row-set.ts`): the same equality
    as DISTINCT. The table cannot spill, so past the cap the query is refused with 53200.
  - PostgreSQL's 42P19, 42804 and 0A000 refusals are made on the parsed text, before any rewrite.
    A text or JSON aggregate in either term, or in a subquery it joins, remains a typed 0A000
    refusal: those aggregates pause and resume their parents, and a recursion cannot be resumed.
- Existing SQL literal syntax/range limits still apply. Native-only
  private interval/arity provenance does not change shipped engine behavior or published types.
- Windows, set operations, recursive CTEs and GENERATE_SERIES, UPDATE … FROM, DELETE … USING and
  MERGE lower too. Numeric ordered sets lower with constant/parameter scalar fractions.
  Still refused (`UnsupportedPlanError`, stage "lower"): JSON aggregates, JSON constructors and paths, array / regex functions, batch UPDATE / DELETE (`batchWrite`), LATERAL the
  decorrelator cannot remove. MATCH/BM25 now lower to the scan route described below.
  `lower/INVENTORY.md` has every construct's status.
- `testing/lowering-differential.test.ts` runs DDL, seed rows, queries (joins, subqueries,
  windows, set operations, recursion included), writes, RETURNING and failing writes through the
  current engine and through lowering + the IR reference interpreter (`testing/ir-reference.ts`),
  and requires identical results; `testing/lowering-pglite.test.ts` and
  `testing/lowering-pglite-m3.test.ts` do the same against PostgreSQL (PGlite), the authority,
  through `testing/pglite-oracle.ts`, and `testing/lowering-pglite-review.test.ts` holds review
  B6-p2b's cases (lazy init plans, set-operation types, FULL JOIN extension, window frames,
  decimal casts, RANGE offsets at NULL boundaries and past 2^53, over exact NUMERIC, float
  infinities and NaN, aggregate signatures over every column type). The reference interpreter
  keeps NUMERIC exact (`testing/reference-decimal.ts`) and RANGE frames follow PostgreSQL's
  in_range functions. `testing/ir-check.ts` checks every
  plan they run: every declared slot filled by exactly one producer that dominates its readers
  (placeholders, the clock, init plans without cycles, apply bindings within their apply), LIMIT /
  OFFSET bounds, positions on both sides, aggregate FILTER / ORDER BY and signatures (every
  aggregate an overload of `AGGREGATES`, no fallback), window
  signatures and frames, recursion widths and work tables (`ir-check.test.ts`).
- Lowering cost (`scripts/lowering-bench.mts`, warm, median on a loaded host): a point read
  ~160 µs, a 3-way join ~350 µs, a 6- to 9-way chain 530–840 µs.
- Under `compileWithDeclaredTypes` the front end keeps constants typed (no folding with the
  current engine's numbers), keeps INSERT values as expressions, marks TRUNCATE and leaves bare
  ON CONFLICT names unqualified; lowering folds integer constants after overload resolution.

### Differential adapter (`testing/differential-adapter.ts`)

- A track implements `NextCore` (any subset of it) and runs the frozen harness against the current
  engine.
- Values are converted to the oracle's representation; known divergences fail loudly.

## Platform facts the design relies on

From the browser storage probe of 2026-11-05 (`scripts/storage-probe/REPORT.md` on the probe
branch).

- **The OPFS sync handle fences on all three engines.** No other context can open, write, remove
  or move a file while its handle is held, even after stealing the lock.
- **The lock frees before the handle.** The lock frees 2 ms–2 s before the handle. Busy shows up
  as `NoModificationAllowedError` on Chromium and Firefox, and as `InvalidStateError` on WebKit.
- **A stolen owner must close its handles.** An owner whose lock is stolen gets `AbortError` and
  must close its handles at once: the steal alone does not stop a hung owner.
- **Keep the hot path on open handles.** On WebKit, a busy tab delays its owner worker's async
  OPFS calls and messages, but not reads or writes on an already-open sync handle.
- **Group commit is essential.** `flush()` is one real disk flush on every engine: 3.4–4.7 ms.
- **Cross-tab round trips are slow on WebKit.** Measured at about 55–65 µs on Chromium, 140 µs on
  Firefox and 280 µs on WebKit (p95 520 µs).

The terminal export experiment can also request `TableScan.transferOutputs`. Unfiltered group
output without locators, deletions or missing columns then decodes into fresh, tight, dedicated
buffers. `"dictionary"` retains dictionary codes and keeps the dictionary charge through output
release; `true` flattens text to UTF-8 bytes as an alternative diagnostic. Only fresh output buffers are marked in
`Transfer.detachableBuffers`. Cached pages, dictionaries, read slabs and reusable output pools
are never detachable. Four batch credits and a four-MiB threshold (plus one batch) bound retained
output, and loan-backed output must be released before the next step. Charges last through
client release, including after detachment or source abort. Terminal scans can provide
`outputBudget`, so dedicated buffers are charged to the result grant from creation. The bench
adopts only buffers marked with that exact result-budget identity; other handoffs copy. Output
reservation waits for retained credits, then shrinks on refusal. A separate output budget that
refuses even one row reports an error; the experiment does not borrow a second grant's loan. Other scan paths keep borrowing.

`MINNOW_EXPORT_SCAN_OWNED_COMPARE=1 npm run benchmark:export` compares borrowed dictionary/copy
output with dictionary-preserving owned decode/adopt output in five interleaved cold attempts. Both use real
TableScan, ResultChannel, owner transfer policy and MessagePort credits through the labelled
bench-only frame adapter. `npx vite-node scripts/scan-owned-bench.mts` isolates scan decode and
frame assembly over memory-backed input, using the real governor and separate query/result grants (setup and warmup cleanup excluded; process/thread CPU
and wall time). It includes output allocations, frame accounting and real in-process transfers,
with four frames held; it excludes MessagePort IPC. `--profile` records one diagnostic pass per
variant, never a performance comparison.
The component benchmark includes borrowed, dictionary-preserving owned, and all-flat owned
variants in five interleaved rounds. The all-flat diagnostic changes text policy and can change
frame counts and wire bytes. Dictionary-preserving ownership still copies dictionary deltas and
capped text fallback in the bench adapter; fixed-width values and emitted codes can transfer.
Bench frame-boundary memory snapshots report charges, including idle pool, active read/descriptor
remainder, decoded output and live frames. Frames overlap the source/result allocation counters;
independent maxima must never be added, and these counters do not partition physical RSS.

### IndexedDB log queue ownership

Log append snapshots and coalescing tails are charged to the backend's governor registration
before allocation. Their charges survive queued and in-flight transactions, even after append
resolves or a tail is replaced, and are returned only after the final reference settles.
Backend-owned log buffers total at most 4 MiB across all batches. At that bound or when a copy
charge cannot fit, append borrows the caller's input and waits for its transaction to settle.
The caller must keep that input immutable and charged until resolution. No size refusal or
uncharged fallback copy is introduced. OPFS writes synchronously and retains no append copy.

The keeper reserves its own input-copy/sort workspace, decoded page objects, bounded output
buffer, encoded page and result metadata through `ByteBudget` before allocating them. It reads
one touched source page and writes one output page at a time. Prepared metadata stays charged
across publication; abort/failure returns it, commit replaces the keeper's retained reservation,
and close releases that reservation. List readers keep decoded objects charged across generator
suspension and release them when the consumer finishes or stops. Startup carries a single page
cursor across read batches, so traversing the root’s page references is linear in page count.

### Bounded free-run arena

`storage/bounded-free-space.ts` is the live extent space's fixed-arena allocator.
The arena is admitted once,
sized with headroom from the initial run count, between 32 and 256 KiB. It never
grows its backing buffer during allocation or release.

At capacity it forgets the smallest free runs and reports `untrackedFreeBytes`.
Allocation remains synchronous and chooses the lowest fit among tracked runs,
or extends EOF. Forgotten ranges are never reused. Their complement is unknown,
not proof that bytes are allocated: releases require an independent ownership
proof. This distinction must also govern publication validation and audits.

Extreme fragmentation can waste free space until reopen. Rebuilding from kept
root lists reconsiders every gap; debt can remain if fragmentation still exceeds
the capped arena. Full recovery follows when coalescing brings the gap count
within capacity. No current-root-only background rebuild is enabled.

### Atomic memory ownership transfer

`CacheMemory.takeFrom` transfers an existing ordinary buffer allocation from a
live grant of the same governor to a registered cache owner. It changes neither
total charged bytes nor peak usage, and never drains the admission queue between
owners. The source loses both allocated and held bytes; its caller must stop
using and freeing that allocation. The destination releases the charge at the
end of its lifetime. Progress-loan capacity remains with the source and cannot
become permanent metadata. Foreign, closed or insufficient sources fail without
changing either owner. This additive operation is optional for structural test
budgets; callers must check support before depending on an atomic handoff.

### Owner-private metadata backing

The store session exposes fixed 60 KiB metadata pages independently of operator
spill. OPFS uses fenced `space-meta` data and `space-meta-index` compact-directory handles. IndexedDB uses negative numeric
keys in `meta`, without a resident record directory. Native misses and writes are
epoch-checked transactions. Writes borrow a prepaid frame until the operation settles.
IndexedDB requires a standalone frame so structured cloning cannot copy a larger
underlying pool. Callers account for the native read response as well as their
own frame.

With an owner governor registration (`createIndexedDbBackend({ registerCache })`, or
`chooseBackend`'s fourth accounting argument), IndexedDB retains at most 32 private pages and
1 MiB including bookkeeping. One cache is shared by sessions of the same lease. Exact standalone
buffers preserve compact 256-byte pages; buffer bytes plus 256 bytes per entry and a 2048-byte
control allowance are charged before allocation. Refused credit selects a native operation with
the caller's prepaid frame. Dirty eviction keeps its charge until the actual native transaction ends, even if a logical
release already rejected, and then wakes pending admission. Page writes update the cached value, reset discards it, and the
last session close flushes and drops entries before a concurrent reopen reads them. Lease loss
refuses cache hits; queued work checks its fence again before touching cached frames. Retained
state is drained or discarded. Without a registration there is no cache.
The cache holds only reconstructible private pages, never durable markers, roots, data or log.

These pages are reconstructible scratch, never a durable root or a recovery
authority. The extent-space opener will reset them under its fence before use;
the operator-spill sweep leaves them alone. Their page encoding is private to
one owner and needs no stored-format migration. The live space stores saved root
lists, retirement tickets and reclaim worklists here.

### Prepaid metadata journal

`storage/metadata-journal.ts` adds a private page-chain primitive with a 512 KiB
workspace reservation. Source phases expose three 60 KiB frames; merge phases
expose four, and native-release phases expose two. The inventory includes one
256 KiB native record response, one bounded 60 KiB boundary copy and bounded
release-range vectors. Six read-only metadata views and raw-list cursor windows
can borrow the separately prepaid 1 MiB read slab. Native metadata writes still
require standalone whole-buffer frames. Eight compact control pages have a fixed direct-mapped cache, covered by W;
payload reads use the metadata store (including the bounded IndexedDB cache) and verify checksums. Callers serialize workspace
use before taking the mutation barrier, and never overlap source and reclaim
phases. Frames and their borrowed slices cannot escape a phase. Journal cursors
and writers retain scalar slots and phase identities, rather than old buffers.

Descriptors, reference counts and queue links live on disk. A cursor retains its
chain until close; releasing the caller's reference cannot make an active
cursor's pages reusable. Returning a whole chain splices its tail onto a free
stack, without a resident page directory. Cancellation can return a partial
writer's chain, including a just-allocated empty page. A native write error
fails the journal closed; reopening resets it and uses durable roots instead.
The initial grant's existing charge moves atomically to the space's lifetime
owner and is returned on close.

`storage/metadata-extents.ts` provides incremental pair spooling, a fixed-buffer
external sort and streaming union/difference. Sorted runs form a disk queue with
scalar head and tail. Exact duplicates may coalesce for root reachability;
retirement inputs refuse duplicates. Offsets keep their full safe-integer
precision. Every copy/sort/merge loop uses the shared task clock. The scalar pair writer
probes it once per 128 appends; surrounding bounded loop checks and the checks before/after
native I/O remain. Cancellation is checked after the final descriptor write as well, and returns the unused
output chain. Native failures preserve their original error while cleanup
returns the resident workspace.

The live space uses these streams for root provenance, ticket eligibility and
bounded reclaim. Sorting a candidate does not authorize it: retirement must equal
the immutable current/new root difference, and incoming ranges must belong to
the current root or supplied sealed writers. One merge proves both conditions with four
read cursors in the prepaid S slab; it does not scan the two roots separately for each proof.
The lossy map's complement grants no authority.

The fixed read slab is allocated only after its cache charge succeeds. A borrowed
slab scope serializes with ordinary cache misses and drains before close returns
its charge. Raw-list reads request IndexedDB records sequentially. Boundary
trimming consumes one old record response at a time and writes slices of at most
60 KiB, preserving the existing byte-record encoding and transaction atomicity.
These I/O limits make the journal inventory enforceable; they do not authorize
retirement or replace the live-space integration tests.

### Slab-backed reconstruction components

The capped free-run arena can borrow a temporary typed view of the paid read
slab, then copy its bounded tracked runs into one admitted lifetime arena.
Copying checks the shared task clock in 128-run chunks. The existing ordinary
charge transfers atomically to the cache owner; publication never grows it.
A borrowed temporary arena returns no slab charge when closed.

`storage/native-extent-list.ts` decodes payload pages through a 192 KiB view of
that slab. It reads up to two nearby pages together, verifies each checksum,
header, coordinate and cross-page order, then exposes one scalar offset/length
pair at a time. It creates no decoded per-extent objects. Between page reads and
shared-clock yields, iteration is synchronous. The input page descriptors stay
with their admitted caller; the live space does not duplicate that descriptor
list during publication.

### Disk-derived retirement composition

Ordinary listed-root startup merges native payload pages and their physical
page allocations straight into the temporary slab arena. Physical-page ordering
uses bounded typed views in S, or external sorting of page coordinates when they
exceed those views. Payload extents are not copied into private storage at open.
A payload naming its own list-page allocation is refused. Generic callbacks
retain the bounded private-chain/external-sort path.

The two immutable descriptor leases transfer their admitted startup credit into
C and remain valid after the startup grant closes. `storage/extent-snapshot.ts`
materializes their private pair chains only when the first publication or audit
needs them. This happens under the workspace lock, before the final publication
barrier, without new admission. Generation-zero retirement debt stays visible in
stats and becomes a disk ticket before any publication can make it reclaimable.
Unused close releases the leases without writing payload chains. The existing
fenced scratch reset and full audit/test-open checks remain. The first operation
that needs the chains pays their copy cost; recovery that publishes pays it
before ready. No background task is scheduled to hide that cost.

`storage/retirement-tickets.ts` keeps its queue links, generations and snapshot
handles on disk. Provisional tail links are committed only with their native
root publication, or unlinked on abort. After publication validates the supplied retirement
claims against the exact immutable before/after roots, the ticket retains that disk worklist
alongside both snapshots. Reclaim observes both R8 guards and drains the validated difference
without scanning the roots again. Startup tickets have no supplied proof and materialize their
full difference before any data release. Both paths drain at most 256 ranges per batch.
Abort returns the proof reference. The private ticket encoding is reconstructible owner scratch,
reset on open; durable database formats and recovery authority are unchanged.
Snapshot references outlive their original owner until
the last ticket finishes. Publication and audit serialize workspace use. A
contending publication lets audit flush a bounded prefix and await its external
producer outside the workspace; the audit restarts on mutation-epoch changes.
No publication holds the workspace waiting for caller/governor memory.

The live composition can borrow private sort/merge inputs and sort scratch from
the paid read slab. Only two standalone control/output frames are then owned.
W also covers one 256 KiB native response, a 60 KiB boundary copy, three bounded
256-range vectors, compact I/O and the fixed control cache (519,104 bytes).
Serial native-list reads also bound index selection to128 entries (16KiB allowance),
so their source phase is412,608 bytes. Private merge/sort is318,400 bytes. Full physical
audit uses W with no cursor frames (404,416 bytes). All fit512KiB. Startup's private cache may admit
its final arena synchronously while holding its temporary slab view; the cache
is not exposed yet and this never awaits an admission or a caller.

### Root and snapshot credit primitives

`storage/root-memory.ts` prepays a 128 KiB bank for five overlapping roots up to
18 KiB each, including current/previous, preparation and the two roots captured
by one serialized audit. Larger frames move ordinary caller credit before
allocation. Copies use bounded task-clock chunks. Root frames carry the unchanged
root-slot header/checksum; native publication borrows that frame until settlement
without rereading slots or making another whole-root copy. Startup processes one
native slot response at a time before allocating the prepaid read slab.

`storage/root-pins.ts` holds pins in an intrusive generation-ordered list, with
no per-generation Maps. Each descriptor and its label are charged before
allocation to the supplied snapshot budget, or a separate non-evictable owner.
The caller keeps its budget alive until release. Release is idempotent and
returns its credit even after the space closes. The live bound is S + R + W + C:
S is the two fixed 1 MiB slabs, R the 32–256 KiB arena, W the 512 KiB workspace,
and C the root bank, larger owned frames, admitted native-list descriptor leases
and snapshot descriptors. Caller-owned
snapshot budgets stay live until release. `stats.retainedBytes` reports the
space-owned charges; caller-budget pin credit remains with that caller.

`write/free-map-pressure.test.ts` generates the review's seed598 durable-load shapes
on memory and the IndexedDB adapter, saturating ordinary capacity during the native
allocator release. Trim and abort consume the prepaid arena without a new charge,
including beside a caller loan. It checks real merge completion, complete rows,
reopen, audit and close accounting. This storage test scopes pressure to allocator
mutation; it does not claim the write path's separate metadata admission policy is fixed.

### R25 startup measurement

`MINNOW_NEXT_STORAGE_REOPEN=1` enables the Chromium storage reopen lane in
`browser-tests/next-storage.spec.ts`: 100k and 1M real, empty-column group roots, one extent per
group, published in batches of 16,384 through `ExtentListKeeper`. The fixture writes the native
MCRT/MCPG catalog tree through the production catalog writer; its manifest never points directly
at logical MCAT bytes. The unit-lane `browser/next-storage-*.test.ts` checks reopen and audit. Each of three reopens uses a
fresh worker over the disk-backed profile. It reports backend setup, fence, session/index loading, extent-space
startup and list-cache bytes read (including coalescing gaps). Root byte counts are separate;
IndexedDB opens data/log byte spaces with last-record boundary lookups and selects persisted
record entries lazily for the ranges the lists, log replay and later operations need. Whole-store
orphan/missing/key/order checks run in audit and test-build open, in bounded 4,096-entry pages
with three bulk requests issued together. Their O(records) cost is outside ordinary open. OS caches
remain warm. This synthetic metadata stress lane reports storage startup. Gate A acceptance uses an actual
S5/W5M load and owner-ready reopening, including write-path recovery and composition.

The Linux Chromium lane also samples `/proc` CPU ticks for this profile's DedicatedWorker
threads and complete browser process tree. Samples bracket reopen after worker-ready and before
cleanup; they include RPC handling, with the host clock's tick resolution (normally 10 ms).
Build, module boot and cleanup are excluded. Data-read bytes count coalesced list reads; root
payload bytes are separate. IndexedDB's native metadata/range lookup time is included, but its
opaque on-disk byte count is unavailable. The fixture uses a real zero-column catalog,
group roots, directory pages and table statistics, not a full SQL workload.

R25 preparation and startup use the worker-wide R23.5 task clock reexported by
`exec/pipeline.ts` (implemented in `task.ts` so storage does not depend on the executor).
No operation entry or resolved read restarts it. Bounded loops check the deadline, yield a real
task when due, and check cancellation on resume. Delta sorting uses an in-place sliced heapsort. Normal listed-root startup decodes
both native payload lists incrementally and merges them directly into the free-map
arena. The physical page index borrows bounded typed S views; oversized page
directories sort only their page coordinates externally. No payload chain is
materialized until publication or audit needs immutable retirement streams.
The allocator union counts previous-only bytes in the same pass. Pair iteration
stays synchronous between native reads and shared-clock slice checks. Payload
work is O(extents); physical page ordering is O(list pages × log(list pages)).
There are no extent Maps or resident retirement index. Native list pages remain
protected until their disk-derived ticket finishes. Every release batch has at
most 256 ranges; allocation remains synchronous among the tracked free runs.
Extreme fragmentation may leave untracked-free debt across reopen until the
gap count fits the arena. Audits use one mutation epoch and restart on any change;
unordered callbacks and audit inputs use bounded disk sorting rather than a
whole-input resident collection. All loops use the shared clock and cancellation.
Timer/cancellation regressions include cached reads, immediate writes and two preparations
sharing one task's elapsed time.

`MINNOW_OWNER_REOPEN=1` enables `browser-tests/next-storage-owner-reopen.spec.ts`, the
actual S5/W5M owner-ready lane in Chromium over OPFS and IndexedDB. It loads the canonical
commerce scale 1,667 / wide 5M × 200-column generators (three wide dimensions included), in
50,000-row transactions through the real write path, using its default maintenance tuning and
a 256 MiB governor. Each reopen starts a fresh worker, opens the real backend and extent space,
recovers `WritePathImpl`, sweeps scratch, and starts the real owner host with no broker.
The executor is a stand-in and is unused before `minnow:ready`; the harness asserts that.
The owner factory acquires handles in `openFence` and runs session/space/write-path recovery
in `open`, as the host contract requires. The default fence deadline is unchanged; the ready
timer includes both acquisition and recovery.

Three wall-only samples report backend/ByteStore loading, extent space, write-path recovery,
and host overhead separately, plus page-observed host ready. Three separate CPU-bracketed
samples report worker and browser-tree CPU ticks for those phases without charging the sampler's
barrier wait to phase wall time. Returned OPFS bytes and IndexedDB cloned byte payloads are
counted per phase, with numeric index/meta reads separate; native IndexedDB disk bytes are opaque.
Build, module boot, metadata collection and cleanup are outside owner-ready. Disk caches are not dropped; residency is not verified.
The reported first `SELECT count(*)` uses real lowering, owner/client protocol and frame delivery,
but a statistics-only executor stand-in: it reads the real write path's row count, not table pages.
Client connection/metadata overhead is reported separately. This is not integrated query execution.

`MINNOW_OWNER_REOPEN_CACHE` can retain profiles outside Playwright's output directory;
`MINNOW_OWNER_REOPEN_REUSE=1` explicitly reuses completed loads marked by the harness, so a
later clock rebase can measure the same stored roots. The report includes actual group, extent,
list-page and native IndexedDB record counts rather than deriving them from row counts.
`MINNOW_OWNER_REOPEN_SMOKE=1` caps each table at 1,000 rows to verify the harness only; those
samples are labelled and never count as Gate A measurements.

The host-ready endpoint is captured in the host’s actual ready callback. Phase counters capture
before awaiting a CPU checkpoint, so reads arriving during that wait are kept in the next
interval. Wall-only checkpoints are synchronous. The owner composition opens with initial maintenance
held, posts ready, and resumes initial flush/merge/recycle work only after the page acknowledges
receiving that message. The work is deferred, not removed: count setup and the first count may
overlap it. The report includes completed counters and in-flight state at ready and after count.
`MINNOW_OWNER_TRACE=1` records native file ranges and logical read call stacks with maintenance
state for diagnosis only; turn it off for timing. `MINNOW_OWNER_DEFER_MAINTENANCE=0` enables the
pre-gate diagnostic comparison without changing the standalone write path's default policy.

The harness returns its unused extent-space startup reservation before opening the write path.
`MINNOW_OWNER_REOPEN_LOAD_MIB` selects the load governor only; reopens remain at 256 MiB.
`MINNOW_OWNER_REOPEN_RESUME=1` explicitly continues an interrupted W5M load after recovery,
quiescence, physical/list audit, schema and complete-batch-prefix checks, and first/last key
probes. It preserves the canonical 50,000-row transactions and generator values. The report
records the load budget and resumed row count. A failed 256 MiB load is a separate result and
is not treated as successful completion within that cap when loading continues at 512 MiB.

R25 delta preparation reserves its copy workspace before reading inputs and checks the shared
clock and cancellation every 128 entries while copying. The write-path adapter passes its
owned vectors directly; it does not make unsliced integration copies.

A flush revalidates its captured schema and index identifiers under the publication lock.
If concurrent DDL changed them while it encoded groups, it aborts the provisional writer
and retries against the current catalog; the published root must carry its catalog’s indexes.

Quiet-table checkpoints and first table roots stay provisional while a publication is prepared.
Only adoption of the durable root installs them, so another flush cannot settle an index build
from a checkpoint the recycler has not published.

Resuming deferred initial maintenance joins the existing flush chain. Close and step-down still
wait for every accepted flush and merge, including work started before the ready acknowledgement.

### Row-lock admission (B6/B5)

Every lowered statement carries `rowLocking`: `none`, `keyShare`, `share`, `noKeyUpdate`, or
`update`, strongest last. The owner must refuse a query whose intent is not `none` in READ ONLY
with 25006, before executing it, including a cached or parameterized statement. Lowering does
not acquire locks or enforce transaction access mode. DML/DDL write admission stays separate.
The shared front end resolves targets through FROM subqueries but never pushes an outer clause
into a CTE. A referenced CTE's own clause and a view's own clause count, including references from
CTEs not consumed by the final SELECT. Only zero-reference CTEs in that query scope are
omitted; declarations inside a discarded outer CTE do not leak into the caller.
Recursive CTE base and step locks both count when referenced only through an unused CTE;
the generated owner campaign covers both with cold and cached plans at all four strengths.
View bodies are included after catalog expansion. The shipped engine uses the same target and
strength helpers. Metadata is retained even for a point read; the owner must check it before
its synchronous fast path.

### Transaction mode items (B6/B5)

`LoweredTransactionControl.modeItems` keeps the written order and duplicates for BEGIN,
START TRANSACTION and SET TRANSACTION. Access items have `value: readOnly | readWrite`,
isolation items have the named level, and deferrable items have a boolean. Other transaction
controls carry an empty list. `modes` remains the final value of each kind; the owner must
validate every item in order before using it. In a savepoint that starts READ WRITE,
`SET TRANSACTION READ ONLY, READ WRITE` fails with 25001, while `READ WRITE, READ ONLY`
succeeds. If it already starts READ ONLY, either list fails. Lowering supplies the ordered metadata; the owner validates it before applying accepted modes.

The parser records CTE reference counts before execution pruning. Referenced bodies remain
as `CompiledQuery.rowLockingCtes`, so catalog expansion includes locking views in a CTE
referenced only by an unused referrer. This admission-only data survives ordinary clones and
worker transport; it is not lowered as an execution input. The strongest intent still wins
when the final SELECT has a weaker clause. Nested query scopes retain their own references.

The retained admission declaration includes both members of a recursive CTE. A step's
locking subquery or view contributes even when the only external reference is in an
unused CTE. Self-reference alone does not count. This is lowering metadata; the owner
must apply it before execution. The shipped SQL enforcement is inherited from Stream A.

### Real-executor M3 coverage

The B7 generated campaigns run joins and windows through real writes, storage and the executor
against PostgreSQL and the shipped engine. These complement B6's broader lowering/reference
campaigns; lowering support does not imply every emitted operation has an executor binding.
The frozen catalogue records typed executor refusals separately from matching executions.

The OPFS export bench opens its read-only extent space with a real 8 MiB startup grant
from the same governor as its caches. Root/workspace ownership transfers before startup
closes; this is setup outside measured export time and does not raise the query cap.

Terminal full-table `exportStream()` execution uses exact non-retaining reads during
admission sizing and exact read-step fallbacks (`ReadOptions.retain: false`). Successful
one-pass window reads keep their existing private coalesced slabs. Cache hits are still
served and kept in place; misses are verified private copies from the fixed read slab,
charged exactly to the lease, without slab-gap or pool-rounding growth. They are released
through the usual lease lifecycle, including cancellation/error cleanup. Shared-clock pacing
continues between synchronous storage continuations. Ordinary queries, filtered scans and
other consumers keep their existing cache admission. The policy survives a disabled optional
coalesced window; it does not skip the gzip/large-value sizing proof or raise the cap.

`npx vite-node scripts/read-retention-bench.mts --compare=REV` runs five interleaved frozen-parent/
candidate component rounds, checks physical frame bytes (including masks, padding and dictionary
deltas), and guards warm repeated reads plus real persisted SQL scans and point selections.
This query benchmark uses `id + 0` to retain its forced-scan control. Ordinary indexed
predicates now use the complete query cursor/fetch recipe. The separate storage point-read
guard is a direct single-blob cache hit; this benchmark still does not measure indexed SQL
point-lookup performance.

`MINNOW_EXPORT_RETENTION_REFERENCE=REV` freezes the entire core at that Git revision on its
ordinary module IDs for a control whole-owner campaign. It is bench-only; ordinary invocations
use current code. Interleave five control/candidate campaigns, each with five exports in its own
persistent renderer/owner, to avoid one policy's shared cache contaminating the other's starting
state. Keep each campaign's post-setup RSS baseline fixed. `MINNOW_EXPORT_ALL_THREAD_CPU=1`
adds process/thread counters and GC tracing; `MINNOW_EXPORT_DIAGNOSTIC_DIR` retains raw traces
and nominal 100-ms RSS timelines. Process CPU includes GC/helper/receiver threads; worker-only
CDP self samples are not an all-thread CPU partition. Actual sample gaps can exceed the nominal
interval under load. `MINNOW_EXPORT_CPU_DIR` keeps raw worker profiles.

`MINNOW_EXPORT_WIRE_HASH=1` is a separate **correctness-only** full-export check: the receiver
chains SHA-256 over frame metadata and all native bytes before relinquishing each frame. Its
extra scratch copies/crypto work invalidate performance timing, so never use those runs as
throughput or RSS acceptance. All automatic benchmark scratch uses `os.tmpdir()`.

The retention follow-up uses the real `exportStream()` path in five interleaved campaign pairs,
with five exports per persistent process and a fixed post-setup baseline in each campaign.
The copied-group profile fixture is not Gate A acceptance. Non-retaining admission/fallback
reads remove the roughly 305 MiB retained page cache: median campaign peak RSS growth falls
from 705 to 231 MiB, beyond the measured spread. Whole-export throughput and all-thread CPU
show no regression beyond spread; two of the first 25 candidate passes still exceed +256 MiB.
A second five-pair comparison of 32 MiB export windows has no RSS improvement beyond spread
and still exceeds the bound in two passes, so the production source window stays at 64 MiB.
The rejected patch and complete records are in `scripts/browser-perf/experiments/`
(`window32-rejected.patch`, `export-retention-result.json`). The final retained implementation's
five full-width physical frame hashes equal the frozen parent. Post-campaign forced GC remains
a diagnostic outside timing and sampled peaks; it is never used between the five passes.
The memory gate and quiet-host throughput target remain outstanding.

### Bounded ranking windows (performance candidate)

`window-topk-plan.ts` recognizes a positive constant upper bound on a sole ROW_NUMBER or
RANK result through direct column aliases. The compiler keeps the original SQL predicate.
It excludes volatile plans, computed intermediate projections, shared window consumers,
parameters and other functions. Native explicit-frame specs keep the ordinary evaluator;
reviewed lowering already canonicalizes ranking frames away, following PostgreSQL's
`windowfuncs.c` support hook. Rank gaps and every boundary peer survive compaction,
first-key rejection and external merge. Large peer groups spill rather than truncate.

The seeded native and real-SQL PGlite suites cover exact int64 low words, non-finite and
NULL keys, both directions and NULL placements, dictionary selections, empty/global
partitions, observed compaction/spill and conservative recognition. Native finish releases
its unused evaluator's credit before resolving. Abort cancels a queued native loan and
fences active spill appends, reads and downstream borrowers before releasing buffers or the
window grant; `closed` includes that fence. The isolated legacy-governor cancellation
histories retain five 600k TEXT values: a 64 MiB cap refuses the complete step above its
8 MiB reserve, while 128 MiB provides a 16 MiB reserve in which the same request queues
and cancels. This is test setup for the complete-step rule, not a production cap increase.
The separate worker benchmark accepts
`--compare-stage windowTopK --window-shape topk` (or `rank`) with prebuilt decoded `--fixture`
batches. Its same-build toggle is a secondary diagnostic; quiet-host acceptance uses actual
complete parent/candidate builds and nine AB/BA pairs, median gain greater than type-7 IQR,
seven favorable pairs, and no reverse-rule regression on the other catalogue shapes.
Delivered columnar frames are the acceptance clock. JS row materialization is outside that
clock and is reported separately. No timing campaign or absolute target pass is claimed here.

### Native retaining-parent checkpoints

The join and window expose pressure-only native checkpoint primitives. These are
internal operator APIs used by the shared JSON/HybridPhase SQL controller.
The planner must checkpoint retaining ancestors only, after the active input push
has become ready and before a window's evaluation starts. Checkpointing a live
descendant returning from `finish()` is invalid.

`HashJoin.checkpoint()` saves build values, RIGHT/FULL match bits and deferred
probe values. `new HashJoin(spec, context, saved)` selects its restored internal
schema; `restore(saved)` copies the prefix into the new admitted join. A saved
`buildComplete` means the planner must skip the already-consumed build sibling.
Previously emitted probes and residuals are not replayed. Match bits travel with
build values through subsequent repartitioning and chunk processing.

A window opts in with `WindowSpec.checkpointable`. Its complete initial native
minimum is `windowRetainingMinimumBytes(types, functions)`, which includes ordinal
scratch and the sort's extra int64 column. Until an actual cut or grouped-store
fallback, it uses the same grouped/columnar/general route as an ordinary window,
without constructing or populating ordinals. Empty-prefix handoffs also keep that route;
buffered JSON producers can hand off without retaining any ancestor rows. At a nonempty
cut, grouped input moves to the
general sort with its original arrival ordinals (including reverse chunk transfer).
An untouched sort saves chronological pre-finish runs and the resident tail, stable
within equal full keys. Restore assigns ordinals to that peer-stable prefix before
copying it to the new general sort. The ordinal is never a peer key or output column.
`checkpoint()` runs before any frame transition; `restore(saved)` preserves peer
and floating ROWS order. The initial recipe conservatively reserves continuation
workspace even when no cut occurs; it does not force a slower execution route.

A proven sole `rank` / `row_number` top-k stays on the bounded route, including under
phase-capable parents. A checkpoint records its current candidates and all boundary peers
for RANK; candidates discarded by an earlier local bound cannot enter any later global
bound. Restoring that union into the bounded sorter is exact, without evaluating a window
or reopening its source. ROW_NUMBER row identity uses the SQL ordering's tie-breaker.
The original arrival count is retained separately from the smaller candidate count. Empty
cuts keep the same fast route, and explicit-ordinal snapshots still use general restoration.
Resident snapshots, grouped fallback, output emission and streamed staging count rows
independently of payload columns,
including a zero-column ranking input. Profiles count original arrivals after a restored
candidate prefix and ordinary sorter input when no checkpoint counter is enabled. Candidate snapshot reads/writes use the same ownership and cancellation
fences as ordinary sort checkpoints.

Descriptor `minimumBytes` and `restoreLoanSlots` are **additional** to the normal
recipe. Window restore needs admitted ordinary reader/copy workspace; it cannot
borrow while another private step is retained. Join restore uses its ordinary
native I/O lane and reports its bounded progress requirement. Descriptors contain
files, types and scalar continuation data, with no old grant, vector, parameter
binding or operator. Saved files close only after successful copying; a controller
must retain cleanup ownership on failure. Late directory writes are included in
spill accounting. Cancellation drains checkpoint reads/writes before old credit
is released, and descriptor close drains every owner before reporting failures.

The native generated suites compare two successive restores with PGlite, including
observed spills, all join kinds, match bits, window peers, non-associative float
sums, NULLs, dictionaries and selections. Separate gated I/O histories cover
cancellation, injected failures and concurrent saved-file closure. These operator
checks complement the generated SQL consumer suites: mixed JSON/aggregate cuts, exact
PGlite rows, pressure, snapshots, demand, owned parameters, concurrent survivors and injected
checkpoint/retirement/admission/restore/close failures. The controller tests also verify exact
additional window restore bytes, consumed-build admission pruning and zero open file owners.
The witnesses are finite; they do not claim exhaustive schedules or browser memory measurements.

Ordinary executor scans parse each complete group root during source sizing, then reuse the
validated facts for their planned columns through a query-local cache. The cold parser still
validates every stored column; complete-root APIs still return all columns and row-id metadata.
Only the planned column facts survive in the cache, avoiding retention of unused column graphs.
The original complete parse charge covers active holds and idle, evictable entries; optional
selection scratch is charged before allocation. Refusal or eviction falls back to ordinary
parsing without raising the read minimum. Readers release sizing holds before execution
admission, and query cleanup drains readers before clearing and unregistering the cache on
success, error or cancellation. Explicit non-retaining exports bypass this memo. Snapshot
visibility and memory read hints remain local to the pinned snapshot.

The executor can reuse the owner's validated group roots across queries. These are private,
governor-charged, evictable views over owned bytes: cold validation checks every column, while
scans materialize only their selected metadata. Complete-root readers still see every column.
Pressure falls back to the ordinary decoder; non-retaining export does not populate or promote
this cache. The stored format and execution minima are unchanged. Ownership, cancellation and
fresh-process comparisons are documented in the docs site's testing reference.

### Window peer emission under complete admission

Initial 4 KiB peer flags share the window's existing prepaid spill/output pool. They
never consume progress-loan room. Remembered keys, staging, decoder and output buffers
continue to use that same envelope. For this window pool, ordinary overflow charges only
the uncovered part of a buffer: one emit step counts its live bytes once, rather than
paying for both unused pool room and a whole overflow buffer. Native minima are unchanged.
Larger resident peer arrays retain their ordinary-credit growth and copy-overlap accounting.
`window-peer-pressure.test.ts` compares seeded structural-key results with PGlite while
a competitor holds all remaining credit; `window-emit-peak.test.ts` checks fitting-step
peaks against the parent accounting model, including allocations on the pool boundary.

### Portable snapshot1 framing (B2)

`format/snapshot.ts` implements the independent portable container, not a native root backup.
The 64-byte MNSN header selects version1 and codecSet1 before a target may be opened. MINSNAP1
archives from Minnow0.x receive `MINNOW_LEGACY_DATA`; there is no conversion chain from0.x.
Each MNSF frame carries at most1MiB, an ordinal, an object and part ID, header/body CRC32,
and zero padding to8 bytes. Unknown selectors, reserved bits, damaged frames, missing footer,
reordering and trailing bytes receive `MINNOW_SNAPSHOT_FORMAT`.

Object IDs are consecutive from1; parts begin at0, continue from1 and end at the next index.
TABLE_BEGIN/END enclose complete blocks of every column in ascending column-ID order. A block
has1–65,536 rows and the same contiguous logical row range for every column. Empty tables have
no column blocks. TABLE_BEGIN contains three u53s (table, schema, column count); COLUMN_BEGIN
contains six (table, column, schema, first row, rows, encoded bytes). COLUMN_END is two u53s
(bytes, rows); TABLE_END one (rows). CATALOG_END is u53 bytes, u32 catalog CRC, u32 zero.
The80-byte footer contains UUID/LSN, catalog CRC, reserved zero, five u53 counts (preceding frames,
objects, tables, rows, column bytes), preceding-stream CRC and reserved zero. Every integer is LE.
The outer grammar alone does not validate column/catalog semantics or authorize publication.

Stream sinks borrow bytes until `write()` settles. Reader frames borrow until advance or close.
Both sides charge their bounded control and encoded buffers before allocation. Reader input
chunks are charged whole while borrowed; producers should yield bounded chunks. Close/cancel
returns all reader charges, including a suspended frame; an already-started sink remains charged
until it settles. A refused or cancelled stream must never be published as a database.

`write/snapshot-export.ts` adds `exportPinnedSnapshot`: it takes ownership of a committed pin,
borrows the matching catalog byte producer, and waits for sink consumption before advancing.
Every exit releases the pin, even when a catalog producer stalls or its cleanup never settles.
Export uses the optional internal `portableSegments` traversal: one temporary segment and
export-owned decoded root at a time; ordinary query segment and cache lifetimes are unchanged.
Traversal close releases its metadata and memory borrows before the next segment.
It emits stable visible row order, including committed memory rows,
with deleted/pending rows excluded. Source pages use one-pass non-retaining reads. The optional
internal memory `portableChunk` hook hands back either a resident borrow or published storage;
a publication during export cannot force a whole large value into a decode buffer.

Portable column1 starts with a16-byte MNPC header: version1, layout tag1–9, zero flags, row count
(1–256), and a zero reserved word. Fixed rows carry validity0/1, then canonical LE value lanes
for valid rows. Floats copy their raw words. Int64 uses signed64; decimal uses signed128 plus
u16 scale and u8 special; interval uses i32 months/days and signed64 micros; UUID uses16 bytes.
Varlen rows are NULL0, or DEFINE1/u32 length/value bytes followed by REF2/u32 code0. Each definition
replaces the one-entry dictionary. This bounded dictionary keeps strings as bytes/codes and streams
large entries across1MiB frame boundaries. Column framing declares and verifies total encoded bytes.
The exporter holds one1MiB payload window, small fixed scratch and one column reader; buffers
for frames, pages and retained dictionary/metadata borrows remain charged separately.
Portable catalog/sequence capture and native load/publication composition are described below.

Stream writers validate the16-byte identity and safe-integer LSN before charging or cloning them.
A failing source iterator's `return()` cannot replace the primary typed legacy/format/cancel refusal;
reader-owned buffers are released even if upstream cleanup fails synchronously or asynchronously.

Long-key reader stage: encoding 2 uses one admitted complete-key head per active input.
Point reads and range fence seeks compare complete bytes on prefix ties. Mixed merges use
owned heads for every input, so a legacy input cannot pin a block lease across overflow I/O.
Merge minima include the actual head capacities; the owner's close signal cancels payload reads.
The production writer and root-publication guard remain unchanged until summary/catalog integration.

### Coverage-bounded streamed ring checks

The ring-growth allocation test uses independent 16,383-, 16,384-, 16,385- and
30,000-row bodies with the original 0x77 fixture seed. A singleton SUM frame
20,000 rows behind the current row preserves the 16,384-to-32,768 growth boundary
without repeatedly adding a 20,001-value frame under V8 coverage. Each result is
checked against the existing window oracle. Moving float SUM arithmetic remains
covered by the generated window campaigns and the PGlite adversarial-float cases.
Allocation observers belong to individual grants, so an abandoned history cannot
observe or restore another history's method. No production deadline or coverage
floor changes.

### Shared full-text semantics (stage 1)

`full-text.ts` exposes the permitted representation-neutral `src/full-text` leaf: tokenizer v1,
plain-value renderer v1, scorer v1, matching and exact corpus-stat helpers. The shipped adapter
alone decodes legacy tagged values and retains its existing compilation cache. Native physical
values use the renderer-2 adapter at the scan boundary in stage 2 below; importing the leaf alone
does not wire native SQL MATCH/BM25. Native execution must charge tokenizer workspace before calling these allocating
helpers and must not adopt the shipped process cache. Dependency tests pin the leaf's complete
neutral import closure; generated SQL comparisons use an independent token/stat/score model.

The shipped FTS row adapter passes its renderer directly to the shared matching/scoring loops;
it does not create a second iterable. NULL/undefined/boolean members skip the renderer, and
NULL-only documents return without allocating term-presence/frequency arrays.
`scripts/fts-row-adapter-bench.mts parent.mjs candidate.mjs` runs ten interleaved AB/BA CPU
pairs with type-7 IQR decisions and per-run load averages. Inputs are ESM helper bundles
exporting `fts` (as in the review probe) or plain helper modules; use the true pre-extraction
parent ac8e2af1, not the slower6088bc57 adapter, as the primary control. This is a helper
component clock, not whole-query or row-materialization evidence.

Wide TEXT/BYTES conditional projections try the ordinary allocation first. Only a denial
selects payload sizing and smaller batches. At a single row CASE/COALESCE/NULLIF borrow
the selected input, preserving lazy evaluation and downstream readiness without a new
worst-case reservation. Failed vectorized expression batches in projections and filters
replay in row order, delivering complete earlier rows before the first data/value-size error. Target
lists evaluate left to right; CASE/COALESCE keep their masks. Replay depends on volatile
kernels staying refused. Other expanding expressions keep their dedicated admission paths.

### Native FTS scan route (B7 stage 2)

`exec/fts-plan.ts` owns FTS workspace sizing, query validation, operator construction and
borrowed-source lifetime fences. The generic planner supplies actual input expressions,
counted sinks and its grant-aware projection progress hook. Scan batch/row demand and
aggregate/result admission remain in `plan.ts`; FTS adds small calls to that compiler seam.
Non-FTS sources skip FTS sizing work. This keeps changes to the common input-size imports
and scan admission independent of FTS preparation.

`lower/fts.ts` lowers MATCH to the R19 non-strict `fts_match` kernel. BM25 appends a native
`fts` corpus operator before WHERE, GROUP BY and demand bounds. It accumulates integer N/T/df
counts over visible input, with a per-document union across repeated columns and prefix terms,
then scores retained columns through the shared scorer. A charged ordinal preserves input
order through the external raw-column spool; there is no input replay or shipped executor.
MATCH filter/projection jobs yield within documents and defer errors to scalar demand.
The wrapper keeps the projection's grant-aware progress hook, including wide conditional
TEXT results, and uses the actual star-route input layout. A MATCH job never replaces the
ordinary projection's bounded, borrowing fallback under competing credit.

A complete workspace bounds UTF-8 decoding, normalization/lowercase expansion, code-point
iteration and 4096 bounded tokens. Source sizing and query length choose one shared workspace
per arena (64 KiB plus 512 bytes per bounded source byte, capped at the legal cell length),
not one reservation per column or row. Catalog missing values and numeric display scale also
enter that bound; unconstrained NUMERIC uses the legal document ceiling until a tighter scale
proof is available. The spool uses the existing charged sort/spill pool;
cancellation fences document jobs, borrowed frames and spill I/O before releasing ownership.
Each immutable literal/parameter query is parsed once per node. Cached terms own at most 32
UTF-16 units each, including a truncated surrogate; they never pin a full decoded query or
normalization source. Per-node query metadata is separately charged before construction.

Native renderer 2 follows PG TIME/array/JSON/JSONB text laws (public FTS page / lead ruling
2026-11-13); the shipped renderer remains 1. Tokenizer/scorer stay version 1. Tests compare
real native SQL against shipped SQL for the common forms and pin the deliberate renderer-2
changes against PGlite. No ready-index route, durable FTS grammars, background builds, snapshot
FTS records or throughput claim is included in stage 2.

The renderer-2 array limit counts PG output characters, not encoded bytes. A borrowed
`visitArrayValue` walk retains bounded rendered fragments rather than a decoded element tree;
large text/BYTEA elements are checked before decoding. The existing allocating array decoder
still returns owned byte elements and shares shape/element validation with the visitor.
PG array quoting uses its six ASCII whitespace characters, not JavaScript's Unicode `\s`.

### Native FTS durable foundations (B7 stage 3)

The central registry assigns five version-1 page grammars: `ftsRoot` (MFTR), `ftsTerms`
(MFTT), `ftsPostings` (MFTP), `ftsDocuments` (MFTD) and `ftsDelta` (MFTL). Every page starts
with little-endian u32 magic, u8 version, zero flags, u8 leaf/branch kind and a zero reserved
byte. Pages are at most 256 KiB; trees have fanout64 and depth at most8. IDs/LSNs use minimal
u53 varints. Token/term totals use bounded exact unsigned bigint varints; totals can exceed
2^53. There are no positions. Dictionary terms use raw UTF16 code units in big-endian order,
including the tokenizer's legal truncated high surrogate; replacing them with UTF8 loses keys.

Postings have delta-coded ascending document IDs and u16 frequencies. Document leaves keep
IDs, u16 token lengths and a renderable bit, distinguishing NULL from empty renderable text.
Both use up to4096 owned typed slots. Term leaves hold up to1024 keys and posting subtree
references. Branch descriptors carry exact subtree fences/counts/token totals. Delta leaves
hold up to64 increasing commit LSNs with document/term roots; document-ID bounds are independent
of commit order. The column root binds semantic versions, schema/generation, mutation epoch,
base/covered LSNs, corpus totals, next document ID and building/ready/invalid state. Only a
building root may hold an owner/expiry lease. A paged directory groups column roots per table.
The reference walker validates child identity, depth, bounds and totals before exposing them.
Every reference, including the initial root, is checked for safe extent bounds and the 256 KiB
page limit before any read or lease allocation. Invalid references produce typed manifest
corruption errors. Unique term counts must agree with equal/distinct fences and cannot exceed
the number of bounded UTF16 keys inside the interval; these checks need no child IO.

Encoding measures before allocating one exact charged output. Parsing reserves a bounded
per-page object/typed-lane allowance before construction; returned decoded ownership remains
charged until release. IO holds encoded buffers until write settlement and read leases through
cancellation; consumers must drain or close borrowed tree iterators. The writer is provisional:
its caller owns abort/publication. Stage3 supplies these trees; the stage4 publication journal below protects insert parts in native
roots. Background base building, cross-column distinct-ID unions and indexed selection remain
later stages; SQL continues through the stage2 whole-corpus scan route.

MCAT21 fields1..7 are id/tableId/columnId/tokenizerVersion/rendererVersion/scorerVersion/config.
Config26 field1 version1 selects the whole fixed tokenizer1/renderer2/scorer1 configuration.
Counter field8 is nextFtsId; MCHG fields15/16 carry a definition/ID for create/upsert/drop.
Definitions are ordered by stable ID, unique per live column, and removed with their table;
dropped IDs are never reused. WAL keeps the existing expected/resulting version preconditions.
Required feature1 marks a stream containing declarations. Unknown semantic versions refuse;
unknown optional fields are read-tolerated only and cannot be rewritten by an older build. Definition fields8..15 and families27/28
remain reserved rather than silently storing future semantics or native lease/coverage state.
Snapshots will rebuild postings from rows; this stage only supplies the portable definition.

### FK action provenance

Native foreign-key records preserve exact explicit DELETE/UPDATE actions. An omitted
ON UPDATE is stored as `follow`, distinct from explicit CASCADE and from PostgreSQL's
NO ACTION default. The schema inspector exposes these modes and stored trigger identities.
MCAT foreignKey10's required field9 carries onUpdate; the outer reader9/writer9/manifest12
gates cover these development bytes before publication. Native RI execution/trigger firing
remain the separate joint B6/B5b consumer described in the inventory. Until that driver is
installed, SQL refuses explicit ON UPDATE modes, ON DELETE SET DEFAULT and informational
rekeys with 0A000, including raw executor requests. These descriptors cannot select legacy
follow behavior or silently skip informational follow. Enforced omitted-update follow,
non-key updates and DO NOTHING retain their existing execution paths.

Current-prefix pins from Statement.readOwn are phase pins, not immutable data snapshots.
Consume/spool every body input before mutation; once mutation begins, all data/index rereads
(including cached segment handles and pre-created index cursors) are forbidden. Retain the pin only for inputView locator
translation through every write batch, then release it. A fresh body gets a fresh pin. Native
entry points assert this with an O(1) statement mutation epoch; ordinary snapshots keep their
immutable contract. Release clears the callback so a retained expired pin cannot retain its
statement. Prefix lifecycle histories assert borrowed chunks, memtables, reader registrations
and the native row account drain to zero.

The trigger runtime's AfterQueue is a bounded FIFO over native scratch pages. Each active frame
has at most two tape epochs: drain the old epoch completely, then switch to events appended by
its RI callbacks. Packets carry scalar command/frame, image and trigger/RI IDs only. The root
registry owns row images and referential keys; the queue owns no per-event Map or file.
TRIGGER_AFTER_QUEUE_BYTES prepays 256 KiB of ordinary workspace per live frame (root plus two nested
body frames). Repeated/spilled events do not increase that minimum. RecursiveTape.eachCopied
copies a bounded scalar window and drops native read buffers/progress loans before invoking
continuations, so a callback can append or run a nested producer without hold-and-wait.
Close fences pending appends, reads and continuations before closing files or freeing scratch;
cleanup attempts both epochs and surfaces close failures. This is a verified runtime component;
SQL firing composes it with the joint controller, compiled body-source host and native
Statement.end hooks (see "Ordinary native SQL row triggers").

TriggerBindingProgram compiles stable (OLD/NEW, column ID) dependencies once. Repeated textual
parameters alias one owned typed scalar; no Date/Number/JS-row or public raw-parameter rebinding
occurs. Projected image leases expose unrequested columns with an explicit unread marker,
never SQL NULL. The body receives its scope only after the lease releases. NULL payloads stay
uninterpreted, decimal tiers/scales and timestamp microseconds survive unchanged, and varlen
copies use exact arrays with task-clock/cancellation checks per 64 KiB fragment. Binding
metadata is prepaid ordinary workspace (maximum live body, not a sum across events); exact
unique payload copies use the shared image progress envelope. Scope close clears native
references before freeing charge. The native projected reader/body host and SQL integration
remain separate: this component alone does not enable firing.

The shipped recursion contract permits primary → audit → mirror, and rejects a further matching
trigger with statement rollback. Root budget 1 and body budget 0 both fire; target -1 may be written,
while RI preserves that signed budget. `TRIGGER_MAX_FRAMES` is 3, an upper bound; callers
prepay only the reachable live frames. The queue
encodes `budget + 1` as a nonnegative scalar; scratch packets retain all three states. Image-helper
count stays one, and copied parameters retire after input spooling, before nested writes. This
keeps the maximum binding minimum independent of depth. The generated component suite checks
the depth boundary against the shipped engine; ordinary-owner qualification is described below.

TriggerBodyRunner controls one prepared body command through an injected TriggerBodyHost.
The host receives the complete modification plan and frozen body metadata, including explicit
assignment IDs. The runner preserves every other plan field when applying the body's repeat
policy. A stale catalog version refuses before opening a pin or allocating a helper.

Each call owns one fresh readOwn phase pin, typed binding scope and scalar input descriptor.
The source host seals the complete input and retires execution-local operators and cached
parameter-vector references before returning. Copied bindings then close before native writes
or nested callbacks. The prefix pin survives all locator translations and input retirement;
cleanup attempts every owned resource and preserves the primary error and cleanup failures.
Cancellation is checked after awaited retirement as well as before effects. No body command
calls statement end, rollback or commit. Its caller verifies command uniqueness, drains that
command's nested AFTER frame, then verifies references; the root owns completion and rollback.

The generated protocol suite uses real native writers, shared bound row rules and PGlite for
commit/rollback, generated output, CHECK and generated NOT NULL failures. Its source host is a
small native-vector fixture, not the compiled provider. B5b's admitted source/registry and B6's
named-trigger controller are integrated by the qualified ordinary owner described below.

### Named trigger controller component

`TriggerController` accepts immutable prepared programs in UTF8 name order and an injected
native command/body capability. It runs BEFORE bodies per row, then merges each accepted
row's user AFTER names with native RI names. The queue is FIFO across the statement: RI
child AFTER events append behind the parent events already queued. A user body's command
gets a nested frame; its uniqueness checkpoint, AFTER drain and residual references finish
before the next body statement. Root `finishRoot()` is a non-ending Statement.end hook,
not a commit or a second native statement.

Static reach supplies the maximum live frame count (at most three) and maximum user plus
RI entries for one row. `triggerControllerMinimumBytes` reserves one fixed queue and one
bounded ordering scratch per live frame. Body producers and the one image/binding helper
are separate prepaid parts of the same root. Queue packets contain scalar IDs; native
registries retain the image/action lifetime. The controller creates no per-row Map or file,
and row-name sorting uses the shared task clock. Root cancellation/close drains pending
callbacks and all queues before its caller releases the native root or its grants.

The permanent PGlite differential exercises this component with injected scalar source,
row-image and RI adapters, real prefix-pin lifetimes, nested frames and observed queue
spills while competing grants hold spare credit. It does not exercise B5b's complete
compiled source/registry/write driver. The ordinary-owner qualification below covers their
joint end-to-end pressure, rollback, FK-action and cancellation paths.

Prepared programs cover every matching trigger on nonnegative-budget routes. The controller
checks actual catalog routes and refuses a missing program rather than skipping the trigger.
A fixed eight-slot scalar route cache is paid by the root's frame metadata; cold scans use the
shared task clock. At spent budget, matching definitions come directly from the catalog:
BEFORE refuses depth immediately, and AFTER queues its ID to refuse at the ordered drain.
An unreachable terminal body need not be compiled or have binding workspace reserved.

### FTS insert-delta page writer (stage4 primitive)

`format/fts-append.ts` streams ordered accepted documents and `(term, rowId, tf)`
postings into the registered native trees. It funds fixed leaf buffers, bounded fanout
frontiers and term descriptors before construction. `FTS_APPEND_MINIMUM_BYTES` includes
that workspace, codec scratch and one maximum encoded output; callers also fund their
input read/sort window. No whole-delta map or native array sort is used. IDs and totals
remain exact; NULL document presence is preserved. Term keys are copied through a bounded
UTF16 scratch lane, so a short slice cannot retain a large caller-owned source string.
IO ownership uses the existing fenced
FTS writer. Returned descriptors retain a transferred charge until their lease is released; release
drops references before refund. The caller owns abort, staging and publication. Its caller is now the stage4 publication path below. Keyed mutation history is published by the path below. Replay/dedupe and stale-writer publication are covered by stage4 below; SQL still uses the scan route.

### Atomic FTS row publication (stage4)

`write/fts-prepare.ts` visits final accepted native row undo ranges. It renders with the owner’s
renderer2 adapter (no write-to-executor dependency), tokenizes with the shared tokenizer, and
writes disjoint document/posting parts using a funded per-document sort (at most4096 tokens).
There is no transaction-sized term map. Rolled-back ranges and deleted pending rows contribute
no documents. Missing semantic capability, unavailable/staged input or preparation pressure emits
an invalidation in the same commit rather than failing a legal row write. Large/spilled/staged
commits may therefore lose acceleration while retaining exact scan results. No insert-throughput
claim is made at this stage; later build/fold stages consolidate parts into the native delta trees.

MFTJ1 (`ftsJournal`) has prepared pages of at most64 entries, linked by checked decreasing
ordinals, and checkpoint pages linked by strictly decreasing actual commit LSNs. A native root’s
`fts.staged` protects the preparation and every payload extent before WAL can name it. Both
small and projected-stream commit codecs append one `fts` claim to the row body. The claim’s
transaction identity is its staging root sequence; its commit LSN is the appender’s actual last
frame LSN, including multipart commits and independent sequence frames. An aborted preparation
has no visible claim. Unclaimed pages leave the next root and retire through the usual R25/two-root
and pin rules. Root publication checkpoints each durable claim before globalLsn covers it.

The complete mandatory FTS publication step shares the native metadata account; its peak is the
maximum of the ordinary publication and FTS phases, rather than their sum. Renderer/tokenizer,
append frontiers, returned descriptors, sealed extent records and growth overlap are prepaid as
one optional step. A refused optional allocation unwinds its provisional writer before selecting
compact invalidation; it never takes a second loan. Cancellation drains page IO before freeing
its buffers, the step, or the grant. Journal references are bounded before IO; the audit walks
all prepared documents, terms and postings, with owned decoder leases.

The B7 native manifest10 (now11 with dual root gates) and commitBody8 selectors refuse older unpublished development bytes
before mutation. MCAT dialect/minimum reader7 is unchanged: the independent manifest barrier
already makes older builds refuse these native bytes before fencing. No supported1.0 predecessor
exists; this is not an upgrade path for 0.x. The public/shipped engine remains unchanged.

### Accepted keyed FTS mutation history (stage4)

The native `deletes` undo record independently invalidates every binding on its table,
including direct writers and referential actions. `Statement.noteFtsMutation` is the accepted
DML seam: it marks an existing accepted row range for upsert (including the insert arm),
update or delete. Zero accepted rows do nothing. An embedded notification slot is charged
before row append and retained with undo; rollback removes it and commit drops undo before
refunding it. Repeated notifications do not allocate. Native delete undo remains the safety net.

At statement completion the check/prefix views retire before prepaying the complete future
journal phase. A reference-free `ftsMutation` effect (body8 tag9) commits keyed history in the
same WAL body as accepted rows, even without an FTS declaration. It needs no new root while
another native publication is held. Only posting/document payload references require protected
staging before WAL. Keyed invalidation dominates insert-part construction for that table.

`write/fts-mutations.ts` prepays bounded table records and shared commit cells before allocation.
R9 fills the cell with the actual appender LSN, without allocation, IO or a per-table loop.
Repeated keyed writes cannot restore append-only eligibility: the first accepted boundary
remains authoritative until checkpoint. Decoder/encoder progress is sliced on the shared clock.
Covered records reclaim only after active preparation and borrowed checkpoint readers drain.
The native metadata account includes every retained record and commit cell through close.

Before global coverage advances, bounded journal pages checkpoint inline history as table-wide
`keyed` events (`ftsId=0`), with the actual invalidation LSN as their monotone mutation epoch.
Posting claims checkpoint at their own commit LSN first; later invalidations get separate
checkpoints, never relabeling an earlier insert delta. Future indexed readers/builders must
combine snapshot-visible pending cells and journal history before choosing acceleration.
Insert eligibility is computed by a sliced pass per table, never by searching all undo for
every inserted range. The commit route uses at most one bounded synchronous hint; unknown or
expired work takes the shared-clock path, with cancellation checked on resume. Accepted
append ranges use their chronological logical-row-ID high-water instead of scanning prior
ranges for each document. No transaction-sized notification map is added.

A capability is checked after the final awaited journal write, not just after payload writes.
If it retired, invalidations dominate every touched binding. Native root publication and the
outer admission/retry await are fenced again before preparation returns. A final check in
LogAppender's serialized section seals a canonical one-byte invalidation disposition in the
LAST FTS effect, synchronously with checksum/queueing and LSN assignment. Streamed claims
queue their final frame after all encoding/IO waits, transferring the existing frame charge;
there is no await or new admission between that check and the LSN. Earlier retirement
invalidates all touched bindings in the same row body; retirement after the LSN is later than
this commit. Replay retains the disposition and checkpoint appends dominating invalidations
before covering that WAL. Raw staged insert parts alone are never accelerator authority.

Preparation receives the workspace baseline admitted before the publication-lock wait. It
checks against that same baseline before each render call; growth cannot silently reset the
baseline or allocate unfunded renderer scratch. Stale work selects invalidation before
rendering. Fixed seal/claim state fits the already prepaid 512-byte FTS publication descriptor.
Ordinary commits without an FTS seal keep their existing append path.

The SQL scan route and shipped engine behavior are unchanged. The new tag is part of the
development FTS unit (now manifest12/body8 with generation-fenced dual gates); it changes no supported stored predecessor.

FTS recovery reads the checked checkpoint head once and passes its actual covered LSN to
`Replayer` independently of global/catalog/ledger and per-table row coverage. A conservative
global checkpoint can lag FTS coverage: rows still replay while the already-checkpointed FTS
claim does not claim newer staging. A newer claim must still name its protected preparation.
Log coverage validation includes the FTS checkpoint; a missing WAL suffix is corruption.
Real-owner COMMIT tests check in-flight, terminal, reopened and checkpointed retries before
native preparation, including a retry while a later transaction owns uncommitted rows.
The fixture feeds native row writers because B5b's SQL modify executor is a separate merge.

A missing/stale composition renderer is an optional write capability, not a stored-format
compatibility decision. Unsupported tokenizer/render/scorer/config or an invalid workspace
selects atomic invalidation. Preparation rechecks across payload IO, including the final
payload await; invalidation dominates any partial parts already prepared. A retained native
writer uses the final transaction catalog's stable FTS IDs, not declarations cached when
that writer was constructed. Required unsupported semantic versions in stored definitions
or pages still refuse before mutation. Live build-generation CAS belongs to stage5; no
ready accelerator is enabled by this write integration.

FTS completion inspects only the current statement's undo interval. Earlier statements in a
large explicit transaction are not revisited at each `end()`. A long current interval follows
the shared task clock in chunks and checks the statement's abort signal on resume. Generated
read-count and injected-clock probes enforce this bound without a host-timing threshold.

The statement signal follows FTS metadata admission through the write hook and native minimum
calculation. Cancellation rejects while competing credit is still held; it does not require
that holder to release first. Completion rechecks the signal so an abort racing with a granted
minimum cannot report successful statement end. Rollback leaves rows and FTS state unchanged,
and the writer remains usable. Commit's existing irreversible R9 boundary is unchanged.

Failed FTS minimum admission restores the transaction's previous preparation state and retires
unused provisional metadata headroom without another admission wait. Ordinary work after
statement rollback can use its already-admitted minimum in the same transaction. Retirement
keeps every allocated buffer, loan and the next step's overlap funded; earlier successful
preparation remains protected.

FTS preparation overlays keep the native root's provisional retirement and build-settlement
bookkeeping through every root clone, including extent-list replacement. Adoption of the exact
installed root drains deferred native staging retirement once (R25); a preparation publication
must not leave that retirement queued for the next table publication.

Native statement rule admission follows the shipped trigger budget: root1 and body0 may
fire, and their body at -1 may write but cannot fire another matching user trigger.
Referential actions preserve that signed budget. The static walk includes rules for both
body levels and distinguishes the same table reached with different budgets; SQL trigger
firing uses the qualified ordinary-owner runtime described below.

### Root registry scratch primitives (staging)

`owner/registry-directory.ts` stores fixed 128-byte records under a namespace, table ID and
row ID. A 30 KiB charged cursor/cache serves all records through one spill file. IDs keep all
53 safe integer bits. Dirty leaves and a copy-on-write radix path go to scratch; row count
never grows a resident descriptor map. Callers provide their own prepaid record buffers.

`owner/registry-fragments.ts` stores variable image payloads in a second shared spill file.
Two 64 KiB charged buffers stream reverse-linked fragments, without an array of page refs or
a whole-value encoding copy. Each fragment checks cancellation and the root task clock.
Close fences pending create/read/write/fill/clock work before releasing either file or credit.
Spill allocation failure, checksum failure and malformed links fail the operation and release
all owned scratch at close.

These are internal building blocks. They do not install `NativeCommandBoundary`, change
`Statement.end`, execute referential actions or enable SQL triggers. Generated component
checks cover record eviction/overwrite, sparse table/row IDs, exact replay, corruption,
constructor failures and cancellation fences. Native statement/provider and SQL differential
coverage belong to the later integration, alongside the existing refusal guards.

`owner/registry-targets.ts` seals original child-identity ranges in the same descriptor file.
Its 1 KiB charged cursor records table-local original-to-current native row versions and
retains no row-ID map. A later update changes the canonical current version; deletion marks
it retired. Replaying an earlier captured range resolves those identities rather than looking
up rewritten FK values. Empty ranges stay independently replayable. Callers must capture all
original `follow` matches before applying any follow action. This component neither finds FK
matches nor schedules writes; those remain native-provider integration work.

`owner/registry-images.ts` and `registry-scalar.ts` capture immutable physical OLD/NEW
vectors in that scratch layout. Full leases return one row; projected leases resolve stable
column IDs and leave other columns explicitly `ROW_IMAGE_UNREAD`, never SQL NULL. The
fixed image helper remains 30 KiB directory + 2 KiB image metadata + two 64 KiB buffers.
Only requested payloads are decoded. Scalar tiers, NULLs, numeric scales/specials and exact
int64/interval lanes survive capture and replay. Retained buffers are charged separately
from one shared transient NUMERIC decoder workspace; column count does not multiply that
workspace. Encode scratch is prepaid before capture. Release clears vector arrays before
refunding them; close cancels progress waits and fences payload I/O and active leases.

These image components use the frozen consumer ABI and pass through the real typed trigger
binding copier in component tests. They do not install a native statement provider
themselves; the ordinary owner does (see "Ordinary native SQL row triggers"). The caller supplies admitted scope/progress and immutable table metadata;
statement/command ownership, row rules, accepted-write hooks and deferred RI execution are
separate integration responsibilities.

`RegistryImages.describe` fills caller-prepaid NEW variable-width sizes from directory
records, without reading scalar payloads or creating an image lease. The root can prepare
writer growth from these exact sizes before borrowing OLD/NEW values. NULL and fixed-width
cells need no variable payload credit. Metadata cancellation and close fence pending backing
reads before returning the registry's fixed charge. Real native primary tests use this path;
it does not supply the compiled body host itself.

`owner/registry-commands.ts` records command/frame ownership, accepted native row IDs and
immutable RI descriptors in the shared directory. Its fixed frame slots retain separate
uniqueness and reference cursors. Every action checks its newly accepted child work, even
when an earlier action already verified the same command token. Retired commands and RI
IDs refuse; signed trigger budgets survive replay. Its command-local target tracker uses
command/table namespace records and 1024-row bitmaps in that same shared directory, with the existing
128-byte scratch record. Nested/reused commands have independent seen state; ancestors
retain theirs. No file or resident Set is created per command. Every directory await rechecks
the input locator pin and live command before target acceptance. RI inputs with a proven
unique captured source bypass SQL repeat tracking so separate actions may rewrite a child.
Close fences pending verification callbacks
before returning metadata credit. This module stores work; native constraint verification,
accepted-write capture and RI execution remain responsibilities of the native provider.

The registry lives in `owner/`: it composes native write access, spill storage and execution
leases. Keeping it there preserves the dependency boundary; `write/` does not depend on the
spill layer or trigger executor. The existing dependency-rule suite enforces that placement.

`owner/command-checks.ts` verifies native command keys without ending the statement. It uses
fresh scoped prefix pins and bounded, root-funded index cursors, stopping after two unique
holders or one reference holder. Projected image leases end before cursor progress is funded.
An already checked command token never covers a later action's accepted rows; obsolete deleted
versions do not produce reference failures. A private fixed account also returns provisional
key buffers when construction fails. Generated tests compare real native key checks against
PGlite and shipped success/failure, including published sources and successive accepted writes.
This checker is a provider component; it does not execute RI actions itself.

`write/credits.ts` also provides a prepared-row reservation for the forthcoming native
primary adapter. The root funds writer growth first, then protects that already admitted
headroom before borrowing an image. One paid 256-byte token keeps reclaim and metadata/merge
transfers from consuming the next primary step. Releasing the token preserves charges for
accepted native buffers; owner close requires the step to be retired.

`write/primary-command.ts` is the private native consumer of that reservation. A root installs
it before any statement writes, prepares progress with no borrowed image, then applies one
complete physical OLD/NEW row. It returns the new native identity and leaves command
uniqueness, references and RI sequencing to the root registry. Retained legacy writers cannot
bypass the installed capability or enqueue legacy deferred work. Complete-row validation uses
the shared bound rules; the root remains responsible for BEFORE and generated evaluation.
Statement end invokes the supplied root checkpoint, and native owner close fences that work
before rollback and account release, including callback failures. Command cancellation releases
its wait on independently owned committed maintenance; staging remains fenced to completion.
A weak completion cache prevents cancelled waits from retaining command reaction lists.

This is a staged internal API, with synthetic final controller callbacks in its native tests.
Native append undo ranges coalesce only within one command identity, including when body
frames are reused. Each retained range keeps one funded FTS flag; registry checkpoints
remain independent of undo-array positions.
Accepted native-primary UPDATE/DELETE calls preserve the same FTS mutation notifications,
funded row undo and atomic WAL history as legacy writers. Ordinary INSERT keeps insert deltas;
rollback and savepoints retire this history with the rows.
Its initial preflight refuses auto-increment domains before writes; wide (`> 16`-column) and
variable/decimal (`TEXT`, `BYTEA`, `NUMERIC`, `ENUM`) indexed domains run bounded per-row
preflight in `owner/native-rows.ts` (enforcing unique `IndexKeyLimitError` and invalidating
oversized non-unique indexes cleanly mid-command).
The ordinary owner's native SQL dispatch installs it, and the compiled body-input host
consumes this continuation (see "Ordinary native SQL row triggers").

`owner/command-execution.ts` assembles the native command boundary over those image,
command and constraint components. Direct RI entries are compared with the canonical
registry record; each completed action verifies newly accepted child uniqueness before
retiring its scalar ID. No token-level cache or outer AFTER drain is used. Complete
reference checks retire command slots for reuse. Callback slots are fixed by the prepared
frame bound, cancellation listeners retire after each operation, and close fences callbacks
and undelivered image leases before returning component credit. The root supplies a real
child-capture/action executor and closes shared scratch/pins afterward. The compiled body host
and the ordinary owner's SQL dispatch use this boundary.

`NativeCommandChecks.captureChildren` seals an OLD parent key's complete child identity
range through the prepaid native support-index cursor and shared spilled directory. It
uses projected key bindings, closes its phase pin/cursor before returning, and retains no
per-child array. Root integration must capture every original follow range before RI
writes and complete OLD/NEW input images before child mutations. Informational references
without support indexes use a projected native scan and the same bounded target directory;
unrelated payloads are not decoded. Invalid enforced support indexes still refuse. This
helper alone does not enable FK/trigger scheduling.

Native command records keep independent accepted-row checkpoints for uniqueness,
original follow-input preparation and reference checks. Completing one phase cannot
suppress another phase or later writes on the same token. The ordinary owner's
SQL dispatch installs its follow preparation and action executor.

### Concrete native RI continuations

`owner/native-rows.ts` runs one admitted BEFORE → generated rules → native primary
continuation and registers actual child-reference and parent-action entries from accepted
images. Generated calculations stay in the shared row-rule scope. Source/image loans and
unused source credit retire before writer growth; immutable OLD/NEW refs survive queued
AFTER uses. A bounded per-frame descriptor list covers one row, not the affected rowset.

`owner/referential-mutations.ts` supplies the concrete registry action callback: CASCADE,
SET NULL, lowered SET DEFAULT, RESTRICT/NO ACTION and original-identity rekey-follow.
Every action seals complete child OLD inputs before mutation, then runs child BEFORE and
appends child AFTER through the containing controller. It never drains outer AFTER work.
Explicit actions normally check newly accepted child uniqueness before each action resolves. Omitted
ON UPDATE follow applies the complete captured command/FK group and checks its child uniqueness
before returning to user AFTER work or another outer RI action. This preserves unique child swaps and
rotations; a nonunique completed group reports23505 with the child constraint identity. Group
links share the root spill directory, with charged catalog-sized headers per live frame. A shared paged
bitmap records each original child once per command/FK, so self-referential follow
cannot recapture its own rewritten versions.
While a follow group runs, nested user AFTER bodies append to its containing queue and wait
for its uniqueness checkpoint. BEFORE bodies, nested RI actions and FK checks remain immediate.
Uniqueness checks on the group's original children, including versions written by nested
commands or RI, belong to that group checkpoint; unrelated rows keep their normal checks.
Original trigger budgets and OLD/NEW images survive deferral. Both original membership and
deferred accepted versions spill through the shared directory with fixed charged metadata.
Producer-share headers are prepaid before source reservation, so the producer's own credit
cannot block their admission.
SET DEFAULT
also checks remaining references to the old parent key; NO ACTION allows an equivalent live
replacement parent, while RESTRICT reports23001. Informational references follow by bounded
scan and skip delete/existence actions. Linked NEW scalar descriptors share parent/unchanged
payload fragments without changing canonical OLD or materializing unrelated values.

These internal components are composed with the actual native writer and B6 controller in
generated PGlite action/rollback/key-order and small-cap tests. The later user-AFTER error
adapter in the per-action uniqueness test is synthetic, not a compiled-body proof. Native
primary preflight still refuses auto-increment domains (wide and variable/decimal indexed
domains run bounded per-row preflight). Native
sequence defaults retain their kernel refusal; RI assignments to generated FK columns also
refuse rather than silently recomputing away the assignment. The compiled COMPLETE-MODIFY body host
is exercised with actual native RI and user-body ordering. Owner admission and SQL dispatch
are enabled for qualified commands; the typed refusals that remain are listed under
"Ordinary native SQL row triggers". No stored format changes.

The source ordinary minimum includes the fixed native decoder/IO workspace. A wider point
read first closes its decoder, arena and pin, returns unused producer credit, then funds the
larger complete ordinary step and retries. Memory hints use the original fixed baseline;
persisted decoders report exact one-row growth. A valid row is not rejected just because that
working step exceeds the shared reserve. Cancellation fences the pending readmission before
returning metadata charge. The in-memory
spill test service looks up append-ordered offsets by binary search, so registry page count
does not introduce a linear scan for every read. Its stored pages remain a test double for
external scratch storage; the governor assertions cover native resident accounts.

`owner/command-reach.ts` prepares only reachable live trigger definitions and actual FK
mutation routes in a charged catalog-sized matrix. It tracks root/body budgets1/0/-1,
keeps RI in its containing frame, includes generated rekeys and informational follow,
and counts one row's queue scratch. Terminal matching triggers remain runtime errors;
their unreachable bodies are not compiled. Its preparation charge retires after pending
task work unwinds. It is one part of the owner's initial reservation, not a complete root
working-set minimum.

### Portable snapshot load

The imported manifest uses canonical empty native FTS state (`checkpoint: null`, `staged: null`):
portable scope refuses FTS definitions. Complete-generation retirement consumes the old R25
inventory, including its FTS journal and payload extents, exactly once. Those bytes stay live
while the previous root reaches them, then retire after the next publication. No old FTS state
is carried into reused table IDs in the imported catalog.

Generated native histories cut every physical replacement-publication step with checkpoint
and committed staged FTS state present. They reopen before retry, prove old payload bytes or
complete canonical replacement, then drain both roots and check exact-once release and zero charges.

`write/snapshot-load.ts` implements the internal portable native loader. Its target factory must hold
an exclusive, recovered and settled owner with no active writer/maintenance, and report logical
emptiness and the actual last LSN. Replacement is explicit. Header and catalog checks precede
target acquisition. The source is read in 64 KiB windows, however small its frames are.
Portable blocks hold at most 256 rows, so what the load writes follows bytes and not blocks:
`write/snapshot-table.ts` appends each block to one open `GroupWriter`, which ends at the size
compaction gives a group (2 MiB decoded). A block's columns are staged in charged memory up to
2 MiB together (less under a small cap); a larger column is staged in writer-owned extents, its
block becomes a group of its own, and the staging is discarded. `SnapshotRoom` (snapshot-load.ts)
sets what stays open across blocks as shares of the governor's cap, and the load proves that room
before it acquires the target. Frames, row coordinates, parts,
metadata descriptors and codecs are charged before allocation. A complete native root with a
fresh log incarnation is published once, only after footer, CRCs, counts and physical EOF.
An interrupted pre-publication load discards staging; retry starts from byte0. Publication
rejection is indeterminate: close/reopen and inspect the native root, never free data it may
reach. Old generations remain under the usual two-root/pin rules, and quota never truncates
the old root/log to make room. Callers reopen the ordinary write path after publication.

Portable catalog1 uses a24-byte PCAT header: magic, u16 version1, u16 reserved0,
u53 common MCAT length and u53 sequence-horizon count. The complete native MCAT stream
follows. Each horizon has u53 sequence ID, u32 decimal byte length, u32 reserved0 and canonical
ASCII decimal (`0` or an optional minus followed by nonzero-leading digits). Horizons match
every sequence in catalog declaration order. Missing/duplicate/unknown IDs, noncanonical
numbers, reserved bits, versions, lengths and trailing bytes refuse before target acquisition.
The central registry covers both objects; no native catalog tags or stored versions change.

`write/snapshot-capture.ts:exportSnapshot` captures the committed pin, immutable catalog and
read-only sequence horizons synchronously before its first await. Output/cancel/error closes
the catalog encoder and returns every capture charge. Later reservations, setval and owner
checkpoints cannot change the archive's restart horizons. Loading writes those horizons into
the new native root; unused reservations may be skipped, and ordinary sequence allocation
continues after load/reopen. Definitions retain ownership, increment, bounds and CYCLE semantics.
Sequences are nontransactional: capture includes already-emitted reservations newer than a
strict row pin's durable LSN. The row snapshot never filters sequence restart state.
A strict DROP retains its reservation history until the DROP is durable, because a pin may
still contain the old definition. New allocations already use the current catalog and refuse
that dropped sequence. Once durable, its retained state is reclaimed.

Catalog validation reuses the full native `Catalog.fromStored` checks before target acquisition:
names/IDs, safe integer ranges, every counter floor, references, typed missing lanes and native
expression metadata. Views, managed tables/views, triggers, FTS declarations, closed text sets
(`allowedValues`), CHECK constraints and missing/backfill vectors are preserved through MCAT/MCHG
and MCRT publication. Offline loading validates every non-null imported value against
`allowedValues`, evaluates `CHECK` constraints under SQL three-valued logic through the
owner-supplied `checkValidator` bridge (low-level callers without a validator refuse with
`MINNOW_SNAPSHOT_SCOPE`), preserves triggers without firing them during import, and reconstructs
bounded native FTS postings/document/term trees and an `MFTJ1` checkpoint before publication.
It never drops those declarations. Required MCAT features refuse; optional display extensions
follow native preservation rules. The encoded catalog copies and full decoded graph are
charged; encoded copies are dropped before target acquisition. The graph must fit the admitted
working step, not an arbitrary1MiB catalog cap. Table rows remain streamed in bounded blocks.
This is an unreleased internal interface, not a public owner command or frozen format.

`write/snapshot-index.ts` reconstructs primary, unique, secondary and FK-supporting runs from
validated logical rows. It decodes only the current index's columns into reusable scalar
buffers, with one charged staging-part lease at a time. Each index keeps one sorted delta across
blocks; a table's deltas share at most 8 MiB (less under a small cap), and the largest is written
as a run when they pass it. Up to eight runs merge at once. A denied allocation or read unwinds
the whole admitted load. Native semantic key limits and long-key encoding2 apply. Invalid nonunique
index definitions remain invalid with empty physical runs, preserving ordinary scan fallback.

Online merges page one continuation piece per sorted input through `mergeSortedRuns`; they
reuse the ordinary merge encoder and funded output-boundary ownership. No complete input
index or unbounded probe-result list is retained. Final native RunRef descriptors remain charged
and subject to the existing manifest capacity. Completed intermediate extents are discarded.
UNIQUE/PRIMARY keys are checked in full byte order across all output pieces. Enforced FKs use
private sorted scratch runs and a bounded merge join against each rebuilt parent unique index.
NULL references skip; explicit FK action modes remain in the catalog. Scratch checks use the
parent's key policy, including when the child's smaller supporting index was invalidated.
All FK scratch is aborted before the final native extent inventory and single root publication.
A checksum-valid constraint violation, cancellation or quota failure cannot publish a partial
result or replace the old root. Import copies values and never fires defaults, generated rules,
triggers or sequence allocation. This implementation makes no native import throughput or size claim.

Complete snapshot replacement borrows the extent space's immutable, disk-backed current-root
inventory as retirement claims. It does not collect old extents in a JavaScript Set or array.
The ordinary exact retirement proof, two-generation delay and snapshot pins still apply;
replacing a larger old database therefore needs no per-old-extent resident load allocation.

The internal loader accepts an immutable `ReplayableSnapshotInput` (exact offset reads) and the
owner's real governor. It admits a complete working step before retaining input. A mandatory
allocation shortfall discards the unpublished attempt and releases its input, staging and owner
before a cancellable admission wait, then replays from offset zero. Only a required step above
the cap is `53200`; optional writer buffers still fall back to existing bounded slabs. The target
factory uses prepaid owner resources and must not wait for admission while inputs are retained.
An opener queued during a discarded attempt may see the old generation before retry completes.
It never sees a partial new generation. One-shot sources spool at the owner edge through
`spoolSnapshotInput` into an exclusive scratch reservation, then follow the same loader path.
The owner declares the maximum borrowed chunk capacity; the copy step is admitted before pulling
it. The spool handle stays charged until `close()`, which releases only its own scratch range.

Portable load validates structured value payloads before reconstructing a native group. Array
version/type/dimensions, null bitmap padding, scalar ranges and internal element lengths must
be valid, not merely checksummed. JSON must be complete UTF-8 JSON. JSONB additionally
checks native Unicode pairing/NUL and numeric exponent, display-scale and precision limits;
plain JSON keeps its own escape/number grammar. Text must be valid UTF-8
within its declared length, and enum bytes must name a declared label. Validation streams from
private staging in bounded windows without constructing an array/JSON value graph. Array
NUMERIC work is bounded by the supported precision; JSON nesting state grows only with depth
and is charged, including resize overlap. Admission and cancellation follow the same replay path.

Replay retries retain only the furthest consumed offset and a constant-size streaming digest,
not source bytes. Before parsing a replay, a charged 64KiB window rechecks that entire prefix;
normal pulling checks the same boundary again before advancing it. A changed length, short
prefix read or digest mismatch refuses with `MINNOW_SNAPSHOT_SOURCE_CHANGED` and no publication.
The digest has two 32-bit mixing lanes and detects accidental source changes; it is not an
adversarial integrity/authentication guarantee. The source must still honor immutable exact
reads. This check also applies to owner-spooled input. Cancellation drains started reads and
returns verification scratch before admission retries.

`Sequences.capture(definitions, budget)` is the stage4 read-only restart-horizon primitive.
It charges its immutable result before allocation and runs synchronously. Unlike checkpoint,
it never filters or prunes reservation history or logs a new reservation. Export captures the
latest logged/restored horizon of each pinned definition, including reservations beyond the
row snapshot's durable LSN. Values already handed out must never be reused by a loaded copy.
Export must capture it in the
same synchronous call as its committed pin, before awaiting output or a catalog producer.
An untouched sequence captures its configured start; restored and setval horizons retain their
exact bigint values. The result stays charged until its idempotent `release()`.
Catalog lanes and logged changes use the common binary MCAT/MCHG codecs; stage4 does not add
a parallel tagged-JSON grammar.

### Bounded retirement inventories (R25/R8)

`ExtentSpace.prepareRetirements(source, { budget, retained?, duplicates? })` captures arbitrary
retired extent/page streams into the same owner-private disk inventory used by complete snapshot
replacement. Capture yields the metadata workspace while a producer waits; sorting and optional
new-root alias subtraction use the existing bounded native merge. Page candidates require the new
root's retained-reference witness (possibly empty). Whole extents may be supplied directly.
The inventory is preparation, never permission to free data: publication still verifies its exact
claims against both immutable root inventories and the supplied sealed writers.

`PublishChange.retiredInventory`, `PublishDelta.releasedInventory` and the extent-list keeper carry
this capability alongside ordinary release arrays. Arrays are a bounded fast path up to4096
entries, saving the measured inventory I/O for small deltas; larger arrays automatically spool.
Alternate extent readers must supply the native retirement service for that large-array path.
The keeper consumes sorted scalar releases in one pass, without a per-retired-extent copy. Its
existing root-list/output-page descriptor bounds still apply. List-page retirements merge with
the inventory claims before the unchanged exact R25 publication check.

Preparation precharges4096B plus the4096B returned owner. Each independent replay cursor charges
65504B for one fixed window and control state. A queued publication charges256B for its borrow
before queuing. Cursor frames never escape a metadata phase; caller source pins remain separately
owned. Release stops new uses, drains started producer/reader I/O and accepted publications, then
returns descriptor credit. Space close applies the same fences. Data becomes reusable exactly
once only after neither root slot nor an old pin reaches it. Crash recovery uses the durable root
lists, never this reconstructible private file. No durable grammar, format version, public API or
shipped-engine behavior changes here; the native FTS builder is not wired to this seam yet.

### FTS preparation retirement

Replacing an unclaimed FTS preparation records at most two owned head references in a
fixed 512-byte control charge. Once the new root is fixed, publication streams the old
journal/tree walk into the existing disk retirement inventory. Its sort/difference
removes duplicates and subtracts the complete new root's retained references. Collection
keeps no payload-sized array and performs no per-extent linear deduplication scan.
The inventory stays owned through list preparation, publication and sink settlement;
accepted reads drain before its charge is released. This is preparation cleanup support;
the native index build controller remains separate.

Resident release lists of at most 4,096 entries are an optional optimization. The
keeper first attempts their complete reservation; a boolean or typed memory refusal
selects the same disk inventory used for larger sources. Other errors propagate.
The disk route admits its smaller working window before copying or consuming entries.

A group constructor may also prepay at most 1 MiB of optional dictionary headroom from
currently free credit: a prepayment ceiling, not a growth ceiling. It never waits for that
spare or includes it in the required minimum. Dictionary allocations keep the remaining
mandatory workspace reserved. While emitting, a dictionary that outgrows the prepaid spare may
take free governor credit synchronously (`Grant.tryGrow`: it respects queued requests and
ordinary capacity and may evict unused caches, but never waits, reclaims or borrows the
reserve); required buffers never grow there. Only a refusal of both turns the rest of the chunk
plain, so the same rows keep the same encoding whenever credit is free, within the writer's
dictionary bounds and cost rule. Plentiful-memory stored inputs retain dictionary pages for
certified grouping/percentile routes.

An idle transaction can retain the writer slot while a recycler queues behind it. That queued
recycler owns no active step: fitting readers can reclaim the dormant writer forecasts before
the transaction releases its slot. Live allocations, prepared rows, active metadata/WAL work
and funded merge handoffs remain owned; recycling re-admits its workspace after it gets the slot.
Phase settlement wakes pending admissions through an account without loan-backed allocations.
It does not release or repay live loans merely to send a wake; loan repayment supplies its own wake.
Funded commit and merge handoffs keep their compound prepayment until the waiting consumer
resumes. Concurrent preparation cannot trade that same credit back and forth. These handoffs
own admitted next steps; unused estimates still return before any new admission wait.

### Bounded native writer ownership

Abort detaches each builder before consuming its reservation. Its remaining disk bytes move
into one scalar writer owner, then into `releasingBytes` for each platform release. A failed
release returns those bytes to the failed writer; successfully freed ranges are not counted
again. Stats and the idle-publication predicate remain exact through every await. Inventory
captures reject an aborting writer; audit waits for its mutation barrier and reports the typed
space failure instead of enumerating an unsuccessful abort's consumed records.
`testing/writer-abort-stats.test.ts` observes those boundaries, including spilled inventories,
fragmented reservations and partial release failures. This changes no stored format.

Native `ExtentWriter` owns a charged window of at most 64 sealed extents. Larger histories
spill through the existing `MetadataJournal` chunk queue, pair sort and retirement-inventory
cursors. Seal ordinals remain monotone across discard and address reuse; a per-part capture
selects ordinals without copying earlier parts. No private inventory is a durable root reference.

`writer.extents.length` is scalar. Synchronous element access/materialization is a borrowed
small-window view; after spill use `snapshotExtents({ budget, since?, signal? })`. The returned
immutable source belongs to the caller until `release()` settles, independently of later seals,
publication or abort. Publication observers consume `addedInventory`/`releasedInventory` when
present, keeping both sources alive through settlement. Small released-array observers retain a
separately charged bounded fast path. Native publication and audit use the same disk sources.

The existing root bank's spare allowance funds transient descriptor controls without reducing
its five-small-frame reserve. Additional owners take ordinary preflight credit before allocation,
then move that credit into non-evictable ownership when their lifetime can exceed their creating
grant. A portable loader can use a different governor from its target: a refused foreign
transfer refunds the caller and uses the target's already-admitted structural credit instead.
No credit moves between governors. Staged descriptors have a separate owner from their data pin: rollback can release a row
memtable before the publication that retires its extents. Close and abort fence accepted I/O, drop
resident windows, then refund exactly once. The existing FTS 4 MiB publication floor is unchanged.

`storage/writer-inventory.test.ts` covers 63/64/65/32,769 sealed records, holes, address reuse and
full/ordinal snapshots. `testing/writer-ownership-pressure.test.ts` covers real native writers
with 65/4,097 extents, publication/abort under competing grants, and plain-row/FTS producers,
exact committed/reopened rows and zero ownership. These are memory/correctness proofs, not
throughput or browser RSS claims. No durable grammar, released API or supported predecessor changes.

Incremental writer captures keep one prepaid chunk-handle/ordinal seek hint. Successive
part cuts reread at most one old ownership chunk plus newly sealed chunks; they do not
rescan the full sealed history. Older cuts fall back to a full walk. The hint retains no
reader, page, array or additional loan and is installed only after successful capture.
`storage/writer-incremental.test.ts` bounds total metadata reads over generated repeated
cuts, checks exact full/backward snapshots and returns all fixed-window credit.
`scripts/next-writer-insert-bench.mts` compares compiled runtimes with interleaved CPU
pairs for ordinary narrow/wide inserts through durable quiescence, using prebuilt columns.

Ownership flushes retain the same 64-record resident window and pack scratch records
into the existing compact journal-page format. A proved strictly ordered captured stream
needs no second sort; arbitrary physical order still uses the shared sort. Small immutable
retirement cursors allocate only their record-count-sized buffer under the unchanged
maximum prepaid allowance. Cancellation before flush attachment drains its partial chain
and preserves the resident ownership for retry. These are private workspace changes.

Current-tail ordinal cuts use a bounded resident input to the same inventory cursors:
copy at most 64 packed extent pairs under the existing 4 KiB owner allowance, with
no journal I/O. The independent copy survives writer abort and creator-grant closure.
It is not retirement authority; publication still needs the ordinary retained-reference
witness. Cross-window cuts use the journal. A due task clock discards the speculative
copy and refunds its ordinary prepayment before falling back; ownership transfers to
the non-evictable account only after a successful copy. Native close fences resident
inputs and their accepted reads before clearing payloads and refunding credit once.
`testing/writer-resident.test.ts` covers these pressure and lifetime histories, and
`storage/writer-resident.test.ts` rejects a small view over an oversized backing buffer.

## Internal public-API preparation

`owner/result.ts` implements the canonical lazy `Result` contract in `owner/api.ts`, behind
internal imports only. Scalar decoding follows DECISIONS D1/D2 and C1–C6: int8 is bigint unless
lowering marks a checked-number result, timestamps are ISO strings with six fractional digits,
and exact NUMERIC retains its display scale. `columnChunks()` aliases flat received buffers;
`column()` concatenates only when requested. Dictionary views retain codes and a stable entry
prefix. Constants expand only for column access. NULL payloads are never interpreted.
JavaScript arrays have zero-based nested dimensions; the original SQL bounds remain available
in the array column's encoded bytes. Caller-retained views live with the Result and must not
be passed to the explicit recycling export API. There is no package entry-point switch here.

The internal protocol client now preserves the PREPARE parameter types and structured admin
reply values that the owner already sends. Ordinary cursors expose column metadata, terminal
completion and immutable dictionary prefixes for the canonical Result decoder. Closing or
returning a cursor releases the owner's stream without detaching consumer-held ordinary
views. An unsent cancellation settles locally, so a later connection cannot run it. Explicit
recycling exports retain their separate return-buffer contract. These are internal transport
bindings; the public entry points and default engine have not switched.

### Internal SQL facade

`owner/database-client.ts` binds SQL calls, opaque preparation, ordinary cursors and callback
transactions to ProtocolClient. `query` and `cursor` accept SELECT plans; `execute` accepts any
statement. The owner checks these rules after lowering. Callback transactions own their
BEGIN/COMMIT/ROLLBACK boundary; savepoints remain available. Their native sessions isolate
uncommitted writes from the default session, and their handles cannot outlive the callback.
Cancellation waits for the native terminal reply: an acknowledged commit wins over abort,
a proved no-effect cancellation returns the caller's reason, and unknown effects stay unknown.

Connection prepared handles use a bounded governor-charged cache, rather than holding a plan
outside its original cache's charge. Executions include the original SQL as an exact fallback
for eviction or reconnection, under the same protocol sequence and ledger identity. Private-DDL
preparation runs in its session and does not retain the private plan beyond that session cache.
The unreleased protocol profile is 9 (inspection ops plus optional owner-side call guards/session binding);
this changes no stored bytes or published package entry. Raw id-only execution requires a live
cached handle; the internal facade always supplies fallback SQL.

CRUD input conversion preserves the native write-request shape, cloned inputs and typed validity.
Native `ComposedSession.write` remains an explicit stub pending B5b's input/admission wiring;
these convenience calls are not yet enabled. SQL execution is tested against the real native
write path/executor. B8's live runtime binding remains separate; native boot is described below.

### Internal native boot

`owner/native-boot.ts` composes an actual backend lease/session, extent space, native write-path
recovery, governor, shared spill service, lowerer and real executor. Recovery precedes scratch
sweep and ready. Startup uses actual charged allocations, without the harness's 8 MiB reserve.
`owner/database.ts` supplies a local no-broker database over this owner; `native-worker.ts`
installs the same composition into the existing owner host/election/lifecycle runtime. Worker
and store barrels remain held for cutover. No test engine or old BlockStore cast is used.

`owner/client-connect.ts` assembles the thin client from one `ProtocolClient`, the existing
owner connector and the canonical database-client facade. Settings are captured before
asynchronous election. Closing waits for this client's started owners to stop, including
startup that reenters close before returning its handle. It does not stop another context's
owner. Backend, worker, broker and platform selection remain explicit internal inputs;
the client bundle includes neither native storage nor execution. Generated MessageChannel
tests use real native owner boot, continued writes after restart and blocked startup cleanup.

The cap is explicit until B4b supplies the reviewed public default/minimum. The base native
write-owner minimum does not fit a 16 MiB cap; boot surfaces its typed 53200 refusal and releases
the fence. Generated ordinary open/reopen tests cover memory and native IndexedDB at fitting
32/64 MiB caps, continued writes, exact values and zero native charges after close. Memory alone uses `MemorySpillService` and a governor-charged fixed-page in-memory snapshot spool,
as the native spill contract allows; durable backends use charged `ScratchSpillService`. This Node
evidence is not a new supported Node product or real-browser qualification. Snapshot replacement
(with `readSnapshotSummary`, `migrate()`, and `storageStats()` on `MinnowDatabaseClient`) is wired
through `native-boot.ts` and `compose.ts`; public 1.0 package cutover remains separate.

### Internal facade callback lifetime

A callback transaction gets a positive session ID for that callback only. Its final
COMMIT or ROLLBACK retires the native session, idle timer and slot after the queue
drains; scoped preparations are unprepared too. The terminal COMMIT outcome remains
retryable in the request ledger. Callback end markers disappear after their final
request is acknowledged, while ordinary disconnected-session fences retain their
existing expiry. Default SQL session 0 keeps its recovery protection.

Client close waits for native requests and cursor cleanup, then native host teardown.
It does not wait for a user callback that may itself await close. Closing fences every
scoped SQL/prepared/cursor entry with `ClientClosedError`; an already committed
terminal reply still determines the outcome. These bindings remain internal pending
cutover; no public entry, option default or stored format changed.

### Internal cutover entries (B6)

`owner/entries/storage/{memory,indexeddb,opfs,auto}` exposes native backends only.
Matching worker entries add the explicit `installOwnerWorker` recipe; import
does not install a handler. The application provides the backend namespace and worker
wrapper. `owner/entries/client` adds `connectWorkerClient`: one existing
election/protocol lifecycle, explicit worker factory/broker/context/locks, no engine
in the client bundle. Native auto selection retains legacy-data/conflict refusal.
No 0.x BlockStore cast, manifest/export/default change or public memory default.
Native parsing explicitly installs its window-input hooks through a used value import.
It does not rely on bare module side effects surviving package tree shaking. Minified
worker-entry execution tests cover row-dependent LAG/LEAD and lazy defaults.

### Result labels

The 1.0 native facade preserves duplicate SQL result labels, as PostgreSQL does.
`SELECT 1 AS x, 2 AS x` has labels `["x", "x"]` and tuples `[[1, 2]]`.
Object rows use the last occurrence (`{ x: 2 }`), as do Kysely, React and NDJSON.
CSV retains both headers and positions. Name-based `column`, `columnChunks` and
`values` access rejects an ambiguous label with `MINNOW_AMBIGUOUS_RESULT_COLUMN`;
use a zero-based ordinal instead. Internal binding names remain unique. The
published 0.x engine keeps its existing numbered output names.

`owner/body-host.ts` seals complete MODIFY inputs through `NativeInputProgram`, using native
scalar parameters and root-backed query grants. Scratch input schemas stay outside the catalog
and WAL; scalar descriptor links build complete OLD/NEW rows without copying payload fragments.
A fixed set of live slots uses command identity, not the monotonically increasing frame ID.
Each input's catalog/schema version is fixed, and native command mode refuses intervening DDL.
Statement input and OLD capture finish before writes. Body parameter copies and execution-local
operators retire before apply; cancellation also fences an accepted asynchronous sink before
retiring its batch, arenas or credit. Command-local paged target bitmaps preserve first-match
root joins without a resident target-ID collection. FTS prefix reads, RETURNING and upsert remain
outside this private host's supported preparation boundary.
Body INSERT is VALUES-only, into any other table; body UPDATE/DELETE remain keyed and refuse
FROM/USING, as enforced by the shared trigger lowering contract.

### Native command graph assembly

`owner/command-root.ts` installs the real primary, registry, RI executor, compiled body host
and B6 controller in one already admitted root scope. `run(typedParameters)` seals input and
returns the affected-row count; `end()` is its sole statement-ending entrypoint. The caller
commits separately. `close()` cancels and fences the root producer and the complete end tail
before retiring graph resources. Failed setup cannot close a different installed primary.
Caller-owned rule bindings, preparation and grants remain caller-owned.

`nativeCommandRootSetupBytes` measures this assembler's setup bound. It excludes caller
preparation/bindings and complete source, image, binding and writer progress. The funding ports
must supply that complete admitted work; this helper is not an execution minimum. The ordinary owner
adds those parts (see "Ordinary native SQL row triggers"). Generated PG traces/errors, an actual compiled follow
observer, foreign-scope/cancellation fences and competing-credit64MiB roots exercise the assembler.
The initial SUM observer probe hit the existing initPlan refusal; no initPlan capability was added.

Store names in the first native format are non-empty, well-formed Unicode, at most 80 UTF-8
bytes, and never normalized. `OwnerConnector`, owner startup and backend selection refuse an
invalid name with `InvalidStoreNameError` (`MINNOW_INVALID_STORE_NAME`) before platform access.
Native OPFS uses percent encoding; dot-only components are escaped as `%2E`/`%2E%2E`.
Canonical storage checks refuse extra fields in IndexedDB byte-index records, reserved MNLF
LSN bits and padding within the acknowledged region, and invalid extent-list bounds. Invalid
post-ack WAL bytes remain unreplayable tail. Private metadata and scratch journals still reset
on open and validate on use; they are not supported durable formats.

### Durable database identity (development manifest 14)

The native manifest carries a required nonzero 128-bit little-endian databaseId after its epoch.
Native creation seeds it under a charged temporary allocation. Normal checkpoints, merges,
sequence publications and WAL recycling carry it unchanged. Portable replacement advances the
target identity, including when the same archive is imported repeatedly. Identity exhaustion
refuses before publication. The source identity and source/target request outcomes are excluded.

This scalar inherits the manifest's gate and is registered as databaseIdentity. The development
allocation above reader 10/writer 10/manifest 13 is reader 11/writer 11/manifest 14; WAL body 9 and the
portable format 1 bytes stay unchanged. No released next/ predecessor exists yet.

The owner protocol binds each client to the durable database incarnation at its first
handshake. A replacement refuses that client, including lost-reply retries and queued
requests, with `DatabaseReplacedError` (`MINNOW_DATABASE_REPLACED`). Close it and open a
new client. This check precedes ledger replay, planning and connection supersession;
ordinary ownership changes preserve the incarnation and normal retry behaviour.

### Portable snapshots through the owner (unexported)

`ProtocolClient` and the `MinnowClient` contract now provide `exportSnapshot()`,
`exportSnapshotStream()`, `importSnapshot()` and `importSnapshotStream()`, with the
existing `signal` and `onProgress` option shapes. This does not change the published
0.x package entry point. The staged 1.0 snapshot guide is in the cutover register.

`openOwner()` and `startNativeOwnerHost()` compose the native backend under the host's lease.
The protocol server uses its snapshot operations automatically. Export pins one committed
view and captures sequence high-water synchronously. Streaming transfers at most one
acknowledged 1 MiB dedicated chunk at a time; cached and borrowed page buffers never transfer.
The writer's small pieces are gathered into 512 KiB chunks (`SNAPSHOT_GATHER_BYTES`): the other half
of the transport's 1 MiB credit pays for cutting the last chunk to its length. A larger piece goes
in 1 MiB chunks without gathering. An export that fails sends nothing it still had gathered.
Native export work and transport are admitted as one complete minimum. A queued export holds
neither grant; this includes private progress, so only a minimum above the whole cap refuses
with `MINNOW_MEMORY_ADMISSION`.
The byte-array convenience method collects the whole archive on the client; use streaming
for large databases.

Import replaces the target. The owner excludes new work, drains commits already in progress
and cleanup still owned by disconnected clients, cancels other work and exports, closes
transactions, and spools one-shot input to exclusive scratch. The replayable native loader validates and builds an unpublished generation, then
publishes only after the footer and checksums. Scratch, frames and native metadata stay
charged. It recovers the physical root slots before answering, including after cancellation,
quota or an indeterminate publication error. A recovered new incarnation proves publication,
whatever the publish call answered (its acknowledgement may be lost after a durable write); late
cancellation can therefore finish successfully. Cancellation ends a reopen that waits for memory,
never one that fits when it is made; the governor decides at the moment the abort arrives.

One function answers every import that fails, from every fault after the root write was called:
the load's, the cleanup's (closing the spool, sweeping scratch) and the reopen's. It decides
whether the import published first. "Attempted" is marked immediately before the store's root
write and "acknowledged" as soon as it resolves, with no other I/O between, so a fault in the
metadata work on either side is on the right side of the line. An acknowledged publish is durable;
an import that never attempted one kept the old database. After an attempt without an
acknowledgement, the reopened store's identity says, else the root slots read before the reopen:
one slot holding a newer root proves it, whatever the other slot does. Then:

- **Nothing published:** the import rejects with the caller's own abort reason when it cancelled,
  whatever else failed (the reopen among them). Otherwise, after a publish was attempted (the
  store refused it, or lost its reply and shows the old root), it rejects with
  `ImportNotPublishedError` (code `MINNOW_IMPORT_NOT_PUBLISHED`), the store's fault as its `cause`
  and a failed reopen of the old database beside it (`reopenError`);
  before any attempt, with the fault itself. A bare storage error from an import therefore means no
  publish was attempted, and the old database stands.
- **Published:** it succeeds when the owner reopened and cleaned up. Otherwise it rejects with
  `ImportPublishedError` (SQLSTATE 40003, code `MINNOW_IMPORT_PUBLISHED`; the fault, the reopen's
  or the cleanup's, is its `cause`), and a fresh open sees it. `classifyError` never calls it
  retryable.
- **Unknown** (the publish was attempted, its acknowledgement was lost, and neither the reopened
  store nor the slots can say): it rejects with `ImportOutcomeUnknownError` (SQLSTATE 40003, code
  `MINNOW_IMPORT_OUTCOME_UNKNOWN`). Its `cause` is the fault that prevented the decision, even when
  the reopen failed too, and its message says that opening the database again shows which database
  is live.

A fault in the reopen or the cleanup leaves the owner stepping down. The reopen holds the import's remaining funding through its waits and
counts it, so one that could never fit is refused at once. Spool credit and input the import never
used are released first, and the slot reads that decide publication are funded too, for the most a
slot holds (a torn one too), from the publish attempt to its outcome only: an import whose cap
cannot hold that beside its funding is refused before it starts, or beside the load's memory
before it publishes (53200), and when the
acknowledgement is lost the slots are read before the reopen (memory/README.md "Holder
inventory"). Failed unpublished imports preserve the old data.

When a cancelled reopen cannot fit at once, or native recovery cannot finish, the owner steps down
unopened and releases its lease. The client reconnects by itself: the next call on that connection
starts a new owner over whichever database is live, the old one when nothing was published. In the
page (`owner/database.ts`) the same object opens the store again at once, whatever ended the import.

Successful replacement ends every old connection with `MINNOW_DATABASE_REPLACED`; open a
new client, including after the importing client succeeds. Failed imports reset connections
and transactions; the connector reconnects to the unchanged incarnation. Transfer handles
never survive reconnects: restart the transfer from the original archive. Ordinary owner
changes still preserve the database identity and exactly-once write retries.

The native catalog/index/sequence scope is preserved: indexes are rebuilt with uniqueness and
foreign-key validation, closed text sets (`allowedValues`) and `CHECK` constraints are validated
offline before publication, managed tables/views and triggers round-trip intact (triggers never
fire during import; trigger and view SQL bodies are checked when they run rather than during
offline import), and native FTS postings/checkpoints are reconstructed offline before
publication. Unindexable index types and unknown future catalog features still refuse with
`MINNOW_SNAPSHOT_SCOPE`; they are never dropped silently.
Native sequence capture is tested through `SequenceAccess`: the current default real executor
does not implement sequence function calls, independently of snapshot transport.

Snapshot imports admit incoming transport and scratch-spool memory together. A queued import
retains no partial transport grant. Replay admission includes the source handle and owner
control memory that must survive retries; a combined minimum above the whole cap refuses
with `MINNOW_MEMORY_ADMISSION`, rather than waiting for its own retained memory.

Native store-name validation and encoding live in the shared, pure `store-name.ts` module.
The thin connector validates the same 80-byte Unicode name domain without importing a storage
backend. This preserves the client bundle boundary and changes no valid name or stored byte.

A flush rechecks that its assembled checkpoint contains the table before preparing its R25
extent list. Ordinary catalog commits can advance a durable DROP while root preparation
awaits, even though the flush holds the publication lock. A checkpoint which omits the table
abandons the provisional writer and releases all fresh output. An older coherent checkpoint
which still contains the table may publish; WAL replay carries the later DROP. Older read
pins retain their values in both histories. This changes no stored bytes or format selector.

### Native write-owner funding boundary

`StatementImpl.prepareNativeStep(rootBytes, signal, { includesProgress? })` stabilizes
native storage before the caller funds its next complete root step. The invalidatable
boundary reports protected row credit, metadata/publication headroom, commit buffers,
active/permanent merge credit and non-evictable extent storage once. It returns idle
forecasts and stages eligible rows first. Temporary reader/result pressure waits with
cancellation; an intrinsic compound minimum above the selected capacity fails with 53200.
Ordinary funding preserves the governor reserve. Only an already-proven complete private
progress step may use the existing whole-cap mode.

Immediate growth can preserve warm WAL and merge windows when free credit funds the step.
Before any queued admission, growth nets all unused forecasts and surrenders dormant working
floors; a warm window never pins credit while waiting. Credit of the writer's own that goes
idle while its growth is queued (freed on the commit or merge account, a commit's window
closing once its log drains, a merge step ending) is checked again: when it funds the queued
growth, that growth leaves the queue and takes it; when it funds the growth only with free
memory, the writer returns what the growth lacks to the governor, which serves the queued
growth before any statement. Either way the growth never waits beside the writer's idle commit
or merge credit for memory another holder must release. Exactly one of the re-check and the
governor serves it. This also lets keyed FTS invalidations append without waiting for an
unrelated held root publication.

Idle readers can retire every unused account forecast. The next native producer re-admits
its row, publication, WAL and merge companion minima in one request before publishing a
witness; it never reports donated credit as still owned. Completed recovery scan credit is
excluded. A relief pass compares the full next publication headroom when deciding whether
to retry or refuse, including headroom not yet funded, so an impossible step cannot spin.

Keep no image, producer borrow or progress loan across preparation or fresh admission.
Include retained preparation/rules/parameters and all simultaneous next-step maxima in
`rootBytes`; exclude the native floor already reported by the boundary. Protect rule and
image workspace separately. Combine `invalidated` with cancellation only while funding,
check before admission and allocation, and retire provisional funding before retrying a
changed boundary. Never replay SQL. Release the boundary before execution/statement end;
use the command's cancellation signal for execution. This internal API does not enable SQL
triggers or change the released API or stored format.

Native OLD-image capture starts with descriptor and point-recipe metadata, not a
publication-worst-case decoder. `TableSnapshot.prepareRead({budget, locator})` retains
only the selected existing owner-charged memory chunk after funding; an already
published source uses its group reader. Exact decode growth retries only after the
recipe, decoder, pin and unused source credit retire. A metadata-only statement phase
fence prevents fresh funding from rereading a logically changed prefix. Generated
32MiB compound-owner tests cover exact payloads, cancellation, publication and phase
invalidation. Memory-source output bounds use the smaller measured logical input,
with each oversized row still covered in full; shifted-prefix generators check that
refinement against native hints. Source alternatives also account for a query sharing
the native writer's governor, without treating temporary pressure as an intrinsic
refusal. Multi-segment queries prepay the existing mixed-source recipe metadata;
the single-segment shortcut remains available. Input-only producers do not reserve a second, unused generic modification
spool. Single complete-key probes use their existing row-ID order; multiple probes
and composite prefixes keep the bounded locator sort. The qualified ordinary owner supplies
SQL trigger dispatch.

Serialized-array CASE/COALESCE selectors use the same bounded projection progress as
text and bytes. Their one-row path borrows the original encoded payload, preserving
shape, bounds and element representation without parsing or an output copy. Array
casts are certified only when their complete physical element types agree.

Native command statements retain their memory policy across end and commit. Ending
the command scope must not reintroduce a future background-merge estimate into the
commit step while another admitted execution retains its workspace. The next live
statement selects its own policy; actual merge acquisition still funds its full step.

Short raw join-key batches borrow one DataView over their existing source bytes
for16–64-byte XXH32 word reads. This is the existing checksum with the same seed
and byte range; long and encoded keys keep their original paths. The view stays
local to extraction, and every key spends the same work before progress/yields.
The incremental ordinary-build component is recorded separately from the short
dispatch baseline in `scripts/bench-evidence/b9-j2-key-view-84d-2026-11-19.json`.

Extent-delta capture remains internal preparation: allocate its immutable descriptor view
before marking an external sink as entered. Internal `MetadataPressure` unwinds the
provisional writer and keeper attempt before retry; an unentered sink receives no abort.
An exception from the actual sink, including that same error class, stays fatal.
`testing/write-sink-capture-pressure.test.ts` generates both boundaries and verifies
reopen, observer attempts and final ownership.

A publication captures quiet index-build coverage together with its catalog cut. Rows arriving
while the root is assembled keep their normal index deltas and WAL coverage; they cannot revoke
that cut's empty index root. A build over existing, uncovered rows still holds the catalog cut
back until its entries are checkpointed. Reopen replays later rows above the table checkpoint.

### Exact aggregate metadata (A1)

Group roots may reference independently checksummed numeric summaries. These keep exact
coefficients, counts, finite display scale and special-value counts for their full immutable
sources. Missing or oversized summaries use the ordinary scan. A consumer must prove complete
coverage of its pinned visible generation; deletes, overlays and partial selections need scan
fallback. Summary validation does not validate unread value pages. Integer and NUMERIC AVG
use the same exact NUMERIC division as the ordinary scan. All summary reads, parses and
arithmetic must be admitted before work.

The reusable trigger ordering campaign lives in `testing/trigger-ordering.test-support.ts`.
`orderingScript(history)` supplies inline native DDL, independently compiled PostgreSQL
trigger functions, seeds, the root mutation and an ordered observation query. The same strict
PGlite runner accepts a `TriggerOrderingFactory`: an adapter runs that history and fences
cleanup before the next one starts. An unsupported native operation must reject, never become
an empty trace or an accepted skip. The original campaign uses the real controller with an explicitly synthetic source/row/RI
fixture. The separate native factory described below now qualifies B5b's concrete command
provider. Production owner admission and SQL dispatch have their own evidence under
"Ordinary native SQL row triggers".
The generated histories vary row counts (including zero and spill-sized queues), before/after
names, UTF8 boundaries, creation order, event and body-command count. Existing controller
contract seeds and run counts stay intact in their separate suite.

### Concrete native trigger ordering consumer (qualification)

`testing/native-trigger-ordering.test.ts` supplies the reusable campaign with the real
`NativeCommandRoot`/compiled body host, accepted primary writes and native RI executor.
Both PostgreSQL and native bodies record their strict sequence with actual SQL updates to
one untriggered text accumulator, before the existing log/audit inserts. This preserves
nested body frames and exact ordering without requiring unsupported volatile sequence defaults.
The original sequence-backed/controller-only campaign stays separate, with its seeds and
counts unchanged. Native histories additionally vary resident/published source state.

The consumer checks accepted root count and reads actual stored trace data after native
statement completion/commit. Fixture close fences the graph, grants, rules and spill files.
The fixture is an already-funded component caller; its spare workspace is not a production
admission recipe. Production admission and dispatch are described under "Ordinary native SQL row triggers".

The native campaign replays the identical seed/arbitraries/four examples in two bounded
case groups, assigning each history by row parity. A ledger audit checks equal generated
inputs, exactly one completed native execution per history, and the combined declared Reach.
The twelve-run configuration and all large histories stay unchanged; split bodies reduce
coverage instrumentation's longest test without changing its deadline.

### Native trigger statement rollback and enclosing savepoints

`testing/trigger-statement.test-support.ts` runs one already-funded native command graph. It drains graph
callbacks and IO before undoing a failed statement; it neither admits a separate pool nor
commits the transaction. Caller-owned rule bindings and grants stay live through that drain.
A close failure after successful statement end needs the caller's enclosing transaction or
savepoint recovery; an ended statement cannot be undone by `Statement.rollback()`.

The native savepoint campaign uses the real writer across several triggering statements,
with independently pinned read-own observations and PGlite comparison. It checks failures
in parent and RI-child AFTER bodies after nested effects, exact statement undo before
rollback-to, successful body effects undone by rollback-to, continued triggering writes,
and exact committed parent/child/log/audit/trace rows. Both generated seeds replay the same
eight runs and two examples in bounded location/parity groups; an exactly-once ledger and declared
Reach audit the split. Its fixed test funding is not production admission.

Inline bodies remain INSERT/UPDATE/DELETE only. CREATE TRIGGER rejects in-body SAVEPOINT or
ROLLBACK with a typed planning error before changing the catalog or executing a body. The
PostgreSQL comparison checks its own trigger-function execution refusal and statement undo;
the different grammars do not imply identical refusal stages or diagnostics. Enclosing
savepoints belong to the caller transaction. The ordinary owner installs the qualified consumer.

The concrete body campaign compares native and shipped INSERT/UPDATE/DELETE bodies with
independently compiled PostgreSQL functions. It checks OLD/NEW expressions, ordered
noncommuting UPDATE commands, DELETE, multi-value INSERT, NULL bindings and exact stored
rows under BEFORE/AFTER firing from resident or published sources. The supported root and
one-further-trigger levels match PG's data. A third matching trigger level follows Minnow's
shipped product cap: native and shipped reject and undo the whole statement, while the PG
function succeeds. The test states that difference explicitly, rather than treating PG's
successful deeper execution as native parity. This is still component qualification;
the ordinary-owner qualification below supplies production admission and SQL dispatch.

The concrete competing-error campaign checks PGlite's first SQLSTATE in thirteen qualified
shapes: input/BEFORE/AFTER, generated and CHECK evaluation, later-row errors, root/body
uniqueness, RI uniqueness/CHECK/BEFORE, and named parent versus child AFTER work. Each
failure must undo every actual source, child, guard, nested log and unique-target row before
an empty transaction commit. The generator varies source width in rows, publication and
trigger creation order. This checks those error paths, rather than claiming all error
precedence is identical to PostgreSQL: native statement-end uniqueness remains the approved
product rule. SQL failed-session policy and owner dispatch are still outside this fixture.

The original-target follow campaign compares exact native stored rows, OLD/NEW log
multisets and nested-body totals against real PostgreSQL execution. Disjoint enforced
rekeys use explicit PG CASCADE. Swaps, rotations and informational references use a PG
reference with stable logical target identities and an explicit relational follow UPDATE;
this models Minnow's documented extension, not PostgreSQL's omitted ON UPDATE default.
Its generated histories vary self/external references, orphans, NULLs, unchanged roots,
publication and nested bodies. A ledger splits the same twelve runs and six examples
per seed between self/external cases and proves exactly-once execution. Native phase/FIFO
laws remain covered by the provider's follow-group campaigns. Observation reads return
retired command credit first; the test caller is still not a production funding recipe.

The native cancellation campaign injects an AbortSignal or a checkpoint failure at the
first, middle and final measured checkpoint of the real root/RI/nested-body graph.
After its fences drain, no failed-statement effects may commit; parent, child, log,
audit and trace rows must be unchanged. Prefix reader registrations, retained chunks,
write-path state, grants and spill ownership must retire. Cleanup aggregates may retain
the original failure as their cause; the comparison does not require Error identity.
The shared pipeline observes even an already-cancelled wait's producer promise, so a
later producer rejection cannot escape as an unhandled rejection. This does not wait
for the producer before reporting cancellation; native source and image cleanup still
fence outstanding borrows separately. Owner cancel-versus-commit and lost-reply policy
remain separate qualification work; the campaign itself does not dispatch SQL.

The native owner funding controller uses the real statement's protected-step witness and
the same governor. It reserves retained root metadata, parameters, rule workspace and the
next source once, then transfers only fresh credit. A changed native footprint retries
funding alone; it never retries SQL or a default/generated expression. Rule credit remains
protected while image metadata is funded. Source/image producers and progress loans must
retire before a fresh wait. Premature root-account close refuses to uncharge live callers.
Generated histories cover both existing admission modes, invalidation, competing grants,
cancellation and cleanup on the real native boundary. The ordinary owner's SQL dispatch
uses this controller.

### Ordinary native SQL row triggers

This path runs a trigger body once per row, as a command of its own. It serves every statement that
"Row triggers in batches" does not, and it is the reference for that path.

The internal ordinary owner dispatches qualified INSERT/UPDATE/DELETE commands through
`owner/native-command.ts`, the real graph, writer, governor and spill service. Root/image
and row-rule funding stay separate. Graph I/O and leases retire before rules and credit.
There is no public override, package-entry change or default-engine switch.

Preparation is metered under a growing reservation and never waits while holding preparation. Each
table rule set and trigger body is charged a base share, linear in stored text
(`owner/native-preparation-bound.ts`: SQL tokens and characters, bindings, and the columns, stored
DEFAULT/generated text and keys of each table the text names), before it is built. The copies of one
source subtree that the shared parser, optimizer and lowering are known to make are charged as they
happen: the private-rebuild copy meter (`engine/copy-meter.ts`) is installed only around native
preparation, and the copy helpers (`cloneTreeValue`, the expression copy sites such as simple CASE
operands, BETWEEN, row predicates, statistical aggregates, alias and merged-column references and
grouping sets, repeated DEFAULT cells and per-join column lists in lowering) charge each node before
copying it. Passes that copied every descendant's list again at each ancestor (top-level name
resolution, correlated references), re-typed every subtree at each node (integer typing, and
datetime typing, which every subtraction asks of both operands) now do work linear in the shapes the
scaling test below lowers. Inner-join ordering no longer allocates closures per candidate conjunct
or rescans the whole conjunct pool per unit and per step: it allocates in proportion to the
conjuncts. Its greedy order still compares every remaining unit at each step, so its CPU is
quadratic in the joined tables. The released engine installs no meter; it shares these passes, so
its compile gives the same results with less work. When a charge does not fit, the attempt is
abandoned: every attempt object and charge is released, and the reservation is admitted again from
nothing at max(known need, min(2 x previous, cap)). A reservation the cap cannot grant beside the
writer is reduced to the largest that fits, so only a known need above it is a typed 53200. Setup,
rule and parameter workspaces, sized from the built preparation, take the same path. Attempts are at
most ceil(log2(cap / first reservation)) + 1. A cached root plan learns its measured need, not the
padding of the reservation that found it, so a later execution admits exactly that need in one
attempt. After every body has run, the root takes one last native step with its idle minima dropped:
the writer then funds the statement-end full-text step beside the root's bytes (only when a
full-text index or pending full-text state exists), so ending never waits while the root holds
credit; a native statement end that finds that minimum unfunded fails rather than wait. A body's
query sizes its batches from what its root can afford beside the writer's protected floor (sizing
only: admission and refusal still use the cap). Parameters are sized for every execution, in their
own admission before the first attempt, because a reused plan can receive values of a different size
(a NUMERIC beyond int64). Wide ROLLUP and CUBE charge every grouping-set array and every lowered
reference to their columns before building them, and each grouping set's member block charges the
parts it shares. The factor that covers a copy's lowered IR (`COPY_IR_FACTOR`, 8) is empirical:
generated bodies retain at most about 0.6 of their charge. Three checks back this: the retained plan
graph against the charge over generated bodies; heap growth after a wide ROLLUP's lowering aborts on
its budget; and a scaling test (`testing/native-preparation-scaling.test.ts`) that lowers each shape
it lists at N and 8N: operator chains over int, numeric, text, boolean, comparison, date, timestamp
and interval operands, date differences, nesting, CASE arms, IN and row IN lists, inner and USING
join chains, grouping sets, DEFAULT rows and correlated subqueries. Array-builtin volume, and the
bytes each JS function allocates (garbage included, sampled by V8's heap profiler, builtins counted
in their caller), must grow no faster than the faster-growing part of the charge. Its limits: a
shape it does not list is not judged; a join chain's metered charge is itself quadratic (each join
lists its inputs' columns), so sites in join shapes are judged at quadratic order and an uncharged
quadratic site there passes (a cubic one fails); a site allocating under 16 KiB at N is judged
against 16 KiB; and it measures the interpreter and baseline tiers (TurboFan and Maglev are off
while it samples, at fixed intervals), so the measure repeats exactly but does not see what
optimized code would allocate. None of these checks proves that every allocation is charged, so a
new kind of copy is caught when it changes scaling or retained size, not by construction.

The same funded/SQL histories run at 32 MiB with `MINNOW_TRIGGER_CAP_MIB=32` and at
64 MiB by default. They compare PostgreSQL BEFORE/AFTER name order, RI and nested bodies,
statement rollback, failed transaction state, enclosing savepoint recovery, successful-body
undo and exact committed rows. Shipped-body comparisons pin the product's one-further-level
cascade rule; a third matching trigger fails with 54001 and undoes the whole statement.
FOR EACH STATEMENT and transaction control inside bodies remain syntax refusals.

Informational-FK capture decodes only the actual key operands, through the publication-stable
point reader. No column payload is borrowed across funding. All original target identities are
sealed before RI writes begin. Internal RI sort keys use fixed-width IDs within the reserved
name family, preserving FK allocation order across decimal widths. User names retain UTF8
ordering around that family; native suffixes are not PostgreSQL OID spellings.

Typed 0A000 refusals remain for RETURNING/conflict/MERGE roots, volatile/FTS/init-plan inputs,
auto-increment domains missing native preflight, parameterized or growing/
structural CHECK/generated workspace. A trigger body subquery with grouping sets runs as
PostgreSQL's does: one set as an ordinary grouped subquery, several (ROLLUP, CUBE, GROUPING
SETS) as a UNION ALL of grouped aggregates. Raw executor calls do not
install this owner controller.

### Native compiled-input phase memory

Native root and body inputs are fully sealed before their row effects run. Their immutable
plans, schemas and small handles stay retained; compiled producer state is admitted and
retired per input. Complete setup reserves the largest compiled producer, rather than the
sum of producers that never run together. Graph I/O, parameter and sink fences finish before
that workspace is returned. This changes no write-owner floor: inactive merges keep the
permanent joint floor, and an active merge still counts once under its existing contract.

### Informational-reference source phases

The native command controller captures informational foreign-key targets through selected
point reads. It seals every original target identity before running referential writes.
Only the actual FK operands are decoded; unrelated payloads and hypothetical publication
buffers are not part of that read. Each point decoder, recipe and payload pin retires before
funding the next source. Native-owned locator/deletion metadata keeps its existing charge.
The visitor does not create an extra output image or retain a decoded key after comparison.
