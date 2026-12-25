# Native credit groups

`MemoryGovernor.admitGroup(options)` acquires a complete minimum with one FIFO
admission and splits it into named native grants. `options.grants` lists each
part's `label`, `minimumBytes` and `spillable` flag. The result has the same order.
Labels must be unique and minima must be nonnegative safe integers. The request
is copied before waiting. No part holds credit while the total waits; cancellation
returns the whole admission, including a cancellation after atomic service but before
the async caller adopts the named grants. A zero-total group creates empty budgets without queueing: it acquires
no capacity and cannot displace a waiting request.

By default, the total uses ordinary capacity, like `admit`. A group whose total
already includes all its private progress credit can set `includesProgress: true`
and use the whole owner cap. Those consumers must progress inside their own
credit instead of requesting a shared-reserve loan. Existing `admit`, `tryAdmit`,
loan and grant methods keep their semantics. This private credit is unavailable
to legacy shared loans; the ordinary-admission loan progress proof does not cover
mixing a private-progress minimum with a consumer that still needs shared loans.

`MemoryGovernor.transferCredit(source, target, bytes)` moves unused ordinary
credit between live native grants of this same governor. It changes only their
held balances. Allocations, owner used bytes and peak bytes stay unchanged. It
returns `false` for foreign or closed grants, or insufficient idle ordinary credit.
Loan-backed bytes and live allocations cannot move. Invalid byte counts throw
`RangeError`. A zero-byte move between live native grants is inert; so is a
permitted move back to the same grant.

These are native grants, not suballocator wrappers. A retained-cache `takeFrom`
can move an allocated buffer's charge out of a grant, updating that grant's real
held and allocation counts. Subsequent idle transfers therefore see the current
balances. A grant's normal release or close returns exactly the credit still in
that grant; it does not return credit now owned by another grant or the cache.
The caller still owns every buffer's allocation, transfer and release lifetime.

## Liveness

A positive group waits once for its whole minimum, holding no partial grants.
Transfers never release into the global admission queue or ask it to reacquire
bytes. An admitted operation can fund its next bounded step even while another
admission waits. The caller must preserve each active operation's required
minimum; this primitive cannot infer a plan's protected credit from its buffers.
It does not authorize taking another operation's minimum, retaining borrowed
progress in a cache, or growing beyond an admitted bound.

`native-credit.test.ts` generates real buffer ownership, transfers in both
directions, cache takeovers, loans, close order, queued admission and cancellation.
Native cache takeovers check every post-transfer allocation and close balance.
`MINNOW_NATIVE_CREDIT_CACHE=1` additionally requires that capability: a governor
without native takeovers cannot pass this integration mode.

## Optional work

Work a statement can do without (a probe that may prove a faster plan) asks for little: what it
usually uses, never more than the progress reserve, and less than the statement's own next step.
Ordinary admissions leave the reserve free, so the request is served soon after it reaches the head
of the queue, and it waits for nothing the statement would not wait for itself. That holds in a
trigger's body too, where the native root funds both the probe and that next step. Past its request
the work grows only when memory is free at once. When it is not, the work gives up: the statement
takes its other plan and returns the same rows, and the refusal is never an error.

A request for the whole read bound breaks this. It can be most of a small cap, and while it waits at
the head of the queue every other statement waits behind it, for something its own statement does not
need. Skipping such a request when it would have to wait is no better: at the default cap the bound
is just over the reserve, so queries that start together lose their faster plan.
`testing/optional-probe.test.ts` checks these rules on the dictionary probe
(`exec/agg/dictionary-probe.ts`).

## Write-owner minimum

The write path admits its row/I/O, metadata, commit and merge accounts together.
The metadata allowance follows the current schema and root, and is revised before larger work; it is not a reservation for the largest allowed format blob.
A merge takes its already admitted credit into a temporary native grant and returns it
when the step settles. Credit is not released into global admission between merge steps.
Idle write estimates may fund that step directly, while live allocations and loan-backed
bytes stay with their owner. Storage can take retained buffers from these native accounts;
there is no second allocation counter that can become stale after a takeover.

Additional growth first transfers idle row estimates, then requests ordinary admission
with cancellation. Before it would wait, the owner's bound relief spills or unwinds dependent
live state (the engine releases its pooled arenas), and idle forecasts are returned. Every byte
still held through the wait (live allocations, loans, protected floors and an active merge)
belongs to the step's complete minimum together with the deficit, and so do the owner's
permanent holdings outside the write accounts: the space's non-evictable storage (fixed
slabs plus `SpaceStats.permanentBytes`: workspace, extent map and root memory) and the
scratch-control grant each native owner keeps. An owner that already holds such a grant passes
it as `EngineInput.ownerHoldings`, bound before the write minimum is admitted, so open, load and
recovery growth count it (a minimum that cannot fit beside it is refused at once); a grant
admitted after open registers through `WritePath.retainOwnerHoldings`. Independently
releasable memory is not counted: budgetless reader pins are charged to the space
(`retainedBytes`) but refunded on release, so growth waits for them instead of refusing, as it
does for query memory. When that complete minimum
exceeds the cap (or ordinary capacity, net of loans, for a step without private progress),
growth refuses at once with the typed 53200 `MemoryAdmissionError`; it never queues a request
that could only be served by freeing its own inputs. A background merge refused this way is
retried once and then left unmerged, without failing the write path.

Merge debt from refused merges is reported, not bounded. Inputs refused twice are not retried
until a new flush changes their level, and they no longer make writers stall for merges, so
level-0 runs can accumulate beyond the stall bound while the cap stays too small for their
merge. The write path's `maintenance.mergeFailures` counts each refusal and
`maintenance.lastMergeFailure` keeps the latest message (the 53200 refusal names the
complete minimum and the cap). Raising the memory cap, or fewer and smaller runs, lets later
merges proceed.
`live-growth.test.ts` and `testing/write-retained-merge.test.ts` generate owners with
substantial live rows and merges beside retained readers.

Limit: memtable rows leave memory only through a metadata publication, so the engine counts
them as required inputs instead of spilling them. That is deadlock-free only while one governor
serves one write engine; two engines on one governor could each keep rows the other's step
needs. `write/owner-claim.ts` enforces the invariant production already follows (one governor
and one write engine per owner, `owner/native-boot.ts`): attaching a second engine fails with
`WriteOwnerConflictError`, and closing (or a simulated crash in test support) frees the
governor. `write/owner-claim.test.ts` pins it. There is no memtable eviction path. Closing the writer cancels pending growth before releasing its inputs.
Metadata allocation distinguishes an individual object larger than the whole cap from
transient pressure: only the former is a typed size refusal. A metadata parse still has
to fit as one step; this does not add a new stored format or a streaming manifest parser.
The owner of an extent-space startup grant returns its unused estimate when handing off
to write admission, retaining any live allocation or outstanding loan.

# Execution admission and bounded read steps

Production memory reads use `MemorySegment.readHint` and the bounded `chunk` path.
The provider fills caller-owned native buffers and cannot widen or replace them. The
metadata envelope is conservative: the uncompressed 2,048-row, 200-column reference
uses about 25.6 MiB including I/O, before outputs and downstream buffers. A query at a smaller cap can
therefore have a minimum above that cap even when its present resident data is tiny.

The cap covers held capacity, including buffers in flight. Temporary pressure is not a
query-size error. A complete execution minimum greater than the whole cap is the typed
`MemoryAdmissionError` at admission. Oversized parameter inputs fail initial admission. Only already-admitted owned copies may
checkpoint during a pressure handoff (see below).

A statement's wait is also bounded by what it keeps while it waits (GOVERNOR-WAIT-POLICY
point 5, `MemoryGovernor.servableNow`): its own grants, what its own snapshot keeps from release
(`WaitingHoldings.pinned`), and, while it holds the writer turn, what the writer keeps until the
statement ends beyond that pin (`LentHoldings.retained(pinned)`; the pin's bytes lie inside the
writer's grants, so they are counted once). Every other holder is finite: the bound is judged as
if all of them had released, never against the memory free now, so a request that only waits for
an independent holder is never refused. Every statement of
a writable transaction holds the turn, a read too: the owner passes the writer's holdings with
the query (`ExecuteRequest.writerHoldings`). This is accounting, not a guess about who might
release.

- What the statement's snapshot keeps from release: a publication or drop leaves memory (a
  flushed memtable's borrowed chunks and key deltas, a dropped table's rows, retired run readers)
  for the readers older than it (`ReaderRegistry.holdUntilOlderClose`). Such a hold returns only
  once every reader older than it closes, so none of it returns while the statement's snapshot
  stays open, whichever other readers keep it too (`ReaderRegistry.blockedBytes`,
  `Snapshot.blockedBytes`). So is what the snapshot's pin of a superseded state keeps (its space
  pin, its root, its group directories and chunks), each object once, except what the current
  state references. A statement counts the pins of every live view it made (its statement view,
  its `current()` view, its `readOwn()` prefix pins, and the executing query's), and reports them
  by identity (`WaitingHoldings.pins`, the engine's `ViewPinSpace`): the governor counts the pins
  of one space together, each hold and object once, however many waiting statements keep it
  (#71 r6). Engine statements report them by identity only: `StatementHoldings` (what
  `StatementImpl.waitingHoldings` and `QueryRuntime.waitingHoldings` return) has no `pinned`
  figure, so the compiler refuses one (#71 r7). A figure (`pinned`, for holders outside the engine
  and tests) counts as disjoint from every other, so two figures for one shared hold count it
  twice: that is how the r6 review's scalar grid refused 36 of its 168 FIFO-feasible cases, and it
  cannot happen in engine code. Counting a shared hold for no
  one (as `exclusiveBytes` did) left two read-only transactions sharing a drop both waiting forever
  (`testing/shared-pin-accounting.test.ts`). A reader's close and a new hold wake the queue at
  once, whatever the writer is doing (a busy flush included): what waiting readers keep changed
  (`testing/reader-pin-wake.test.ts`). A pin of the current state keeps nothing a reader returns
  and reads no directory.

- When the writer runs no work of its own, its holdings are exact: everything it holds beyond
  its registered lifetime holding stays while the turn is held, except what reclaim returns
  (row credit above the row floor, metadata credit above the prepaid step). That is the row
  floor or every memtable's rows if more (no idle spill runs with the turn held, and no flush
  starts on its own: a flush must cover a whole commit, so frozen memtables whose commit reaches
  the live memtable wait for it), the prepaid metadata step, and all commit and merge credit
  (their forecasts return only once the turn is free; the writer's own memtable rows may take
  them, `WriteCredits.fundFromIdle`).
- While the writer runs a flush, merge, commit or log append, that work may move idle credit
  between its accounts and release it, and retire the metadata step it prepaid. Only the
  memtable rows that work will not publish count then, so the value is too large, never too
  small: nothing that could fit is refused.
- While the writer's growth waits in the governor (a merge's credit, a flush's or merge's
  metadata), everything the writer holds counts, beyond its lifetime holding. That growth is
  holder growth (the maintenance tier, below), served before every statement request, so the
  bound runs the governor's own maintenance queue as the drain runs it: scanned (any that fits is
  served, in any order), with the drain's room rule
  (`roomShortfall`: every request fits the cap; an ordinary one also fits `cap − reserve`, where
  loans and idle credit do not count), from the state the statement could reach. A queued holder
  holds what its work holds until it is served, whether or not the statement holds the writer
  turn, so that counts as kept. The writer's growth names its holdings by the one figure it lends
  them by (`NativeGrantGroupOptions.owner`, the engine's `writerHoldings`): its accounts beyond its
  registered lifetime holding and the statement's pins inside them, counted once whether the
  statement holds the turn or not, the loans inside the accounts it keeps beside the statement's
  as loans (a loan in an account the statement keeps is the statement's; #71 r11 review P1: counted
  twice, an impossible request waited forever); and of each account, what its
  work returns once served (`returns`: what it holds above the floors it keeps). Growth that fits
  is served and its work returns those bytes: per grant the most any served work names, never the
  sum. The writer's holdings, and any other grant a holder names, are free whole once the last
  queued holder holding them is served (unless the statement holds the writer's turn): a
  statement's grant that several of its queued holders keep is counted with the last of them,
  never retired with the first (#71 r7, `memory/holder-grants-generated.test.ts`). A queued
  holder that waits for its statement (a range cursor, a native root's step, an identity
  migration) names what its statement keeps instead (`holdings`): its grants and pin count until
  it is served, its lent owner by the owner's one figure, and it is itself bounded by them. Every
  engine holder reports by one of these forms (the "Holder inventory" below). A queued holder
  that names none of `returns`, `owner` and `holdings` (only an external or unknown one) holds
  credit nobody named: it counts as served only once it fits beside what is held now, less the
  waiting statements' own spillable grants whose reclaim is not asked yet. The drain serves the
  maintenance tier work-conserving, so one still queued does not fit now, and nothing below it is
  reached while it waits (#71's FIFO rule, every holder ahead of it judged beside what is held
  now, decides nothing more here). A statement may then be refused that waiting would have served,
  never left waiting
  (`testing/servable-holder-keeps.test.ts`, `testing/holder-kinds-r4.test.ts`). Every pin lies in an
  owner's accounts (`LentHoldings.retained`: the grants "hold too" what the statement's snapshots
  pin). Pins reported by identity (`WaitingHoldings.pins`, a `PinSet`) count once per space as a
  union, however many members keep the same hold, and lie in the owner of their space
  (`LentHoldings.pins`, the writer's), else in none: never in another space's owner (#71 r6).
  A pin reported as a figure (`pinned`) lies in the owner its member lends; a waiting statement's
  that lends none (the session and admission tiers) counts on its own, beside every owner's figure
  (#77 r3: placed in the one owner counted, it hid that owner's account when the pin lay in an
  owner no waiter names, and a knot went unrefused; engine statements pin by identity, so only
  figures from outside the engine refuse early here); a holder's kept bytes (a snapshot
  load's) lie in none. Each owner's figure leaves out the pins counted in it, `retained(their
sum)`, so each counts once. An owner's figure is never more than its grants hold (test builds
  throw `OwnerFigureContractError`). A pin is counted whole beside a grant the statement keeps, even
  when its bytes lie inside that grant (#71 r9 review P2; a declared limit, lead ruling
  2026-11-30): the owner's report names a space and its accounts, not which account holds which
  pinned bytes, and the engine's pins are not all inside the writer's accounts (a reader hold can
  keep a grant of its own, `write/statement-view-pins.test.ts`). The cost is an early refusal,
  typed 53200, never an admission past the cap (`memory/shared-grant-pin-limit.test.ts`);
  per-account pin reports by owners are R* PR 4's. An owner's figure is placed by account when the
  owner says where it lies (`LentHoldings.retainedIn`, #71 r11 review, lead ruling 2026-12-01; in
  the order and the ledger's all-fit check alike): the figure less its share in the grants members
  keep, which count whole there, is what the owner keeps beside them: exact. **The contract:** an
  owner whose grant a member keeps, beside other grants with bytes in them, places its figure (a
  figure alone says how much stays, not which grants hold it). Test builds check it
  (`MINNOW_REQUIRE_HOLDER_REPORTS`): the members keeping such an owner's grants are refused
  `OwnerPlacementRequiredError` (SQLSTATE XX000), and `servableNow` throws it for its own caller;
  the knot check's cache reads each placement at the same pins as the figure. Production counts an
  unplaced figure beside the kept grants, as far as the owner's other open grants hold it
  (`min(figure, outside)`, #71 r10 review P1 3: taken out of a kept grant, it counted room that
  never came back, the order seeing everyone fit), never above what can come back; an owner whose
  every byte lies in kept grants needs no placement. Either way less what served work returned.
  A loan in a grant a member keeps is that member's: an owner counts only its other grants' loans
  (#71 r11 review P1). No SQL path keeps its writer's account, so the engine's writer never meets
  the contract (`memory/owner-figure-placement.test.ts`, `memory/holder-grants-generated.test.ts`).
  An owner's grant list is read guarded wherever it is read: where the order first meets the owner
  (`OwnerAsRead`, whose list the order's state, `ownerKey` and the ledger then read), and in the
  knot check's inputs, which read a queued job's owner again inside their own guard (#71 r11
  review P3: read again, unguarded, a throw escaped through an unrelated release; #77 r4 review
  finding 4: "once a pass" overstated it). A lent owner's figure is likewise read once, guarded,
  and that value decides whether its statement keeps credit (`#keeps`; #77 r4 review finding 2: it
  was read again, unguarded, and a throw escaped). The knot check caches no order beside an owner
  that places its figure (`retainedIn` has no shape in the pins; #77 r4 review finding 1). Bytes that
  move into an open grant (a carved or adopted grant that ends, `transferCredit`) run the knot
  check at once, which refuses a member the order can no longer serve and serves nothing; only a
  refusal serves those behind it (#71 r11 review P2: a waiter keeping that grant waited until an
  unrelated wake; a full drain there gave a writer's moved credit to queued holder growth and its
  step spun; `memory/governor-r11.test.ts`, `memory/serving-parent-generated.test.ts`). So do
  bytes an owner frees in a grant it keeps (`Grant.free`): they are idle credit its figure counts
  (`retainedWhileOpen` counts each account's idle bytes), and a waiter lending it may now be above
  its bound (#89 r3: nothing judged it, and a write step waited until the stall detector). A free
  judges, and serves nothing: a waiter the freed credit could serve once reclaimed is served when
  the owner's reclaimer is asked again, which the owner's own free path does (the write path's
  `MetadataBudget.free` → `WriteCredits.notifyReclaimable`, a `release(0)`); a holder that frees
  a grant directly wakes nobody (#89 r4 review P2-2: a test's direct free left a step servable by
  reclaim waiting). A free in a grant no bound reads judges nobody. What a free costs (one waiter,
  1M pairs, #89 r4 review): about 2 ns with nothing queued, about 7 ns beside a waiter whose bound
  does not read the grant, and about 2 µs when a waiter's bound counts the account's idle bytes
  (growing with the knot's members and owners); only frees in the writer's accounts while its
  turn's statement waits pay that (0 to 56 of about 37,000 frees per SQL probe run). A move of
  idle credit drains as before. While an owner's own work waits as holder growth, its accounts
  gain no ordinary memory (growth is refused while anything is queued, new admissions queue
  behind it, a loan comes from the reserve), so a queued job never comes to need more than it
  could get (the #77 r3 review's question; `memory/job-owner-growth.test.ts`). One kind of growth
  does not wait: what a running statement fails without (`Grant.reclaimRoom` with `required`: one
  row's expression, one value's bytes) takes room that is free although others are queued. It only
  grows the statement's own grants, never an owner's accounts, and ends with the statement, which
  is what the waiters wait for; a waiter that keeps the grant is judged again at once. With no
  ordinary room left, that one row's step is lent from the reserve, only if it can be at once
  (`QueryRuntime.borrowForRequiredStep`)
  (`memory/reclaim.test.ts`, `testing/beside-cursor.test.ts`). One owner is one set of grants,
  whatever object reports it (`ownerKey`): two owners that share a grant stay two (keyed by the
  first grant, two owners sharing a bookkeeping grant counted as one figure). An owner figure that throws at the pins in it keeps everything the
  owner holds there (never a larger bound), and the drain refuses the owner's queued jobs, typed
  (#71 r6 P3). The order recomputes it as members leave, so a served member's pin goes back
  to its owner's figure (#71's walk, whose figures are fixed at its start, keeps such a pin counted
  instead; #71 r5 X1). Growth that never fits blocks every
  request behind it: the value is 0 or less. A `holdings`, `returns`, `owner` or `onLeave`
  callback that throws refuses only its own request, typed (`GovernorCallbackError`, SQLSTATE
  XX000, unless what it threw has a SQLSTATE), and the drain goes on; in `servableNow` (which has
  no side effects) a holder whose callback throws counts as one that named nothing. Bound and drain
  share one room rule (`roomShortfall`) and serve the tiers in the same order
  (`memory/servable-queue.test.ts`, generated in `memory/servable-queue-generated.test.ts`, where
  every refusal is replayed unbounded). They differ in order within a tier: the bound (and the
  knot check, `#bank`) serves the admissions in any order, where the drain serves them FIFO and
  lets the admissions' head past the session tier after `SESSION_BYPASS_LIMIT`; and it leaves out
  requests that carry no holdings (finite: they hold nothing while they wait). Both decide only
  what can never be reached, which no order changes: who goes first does, never whether a request
  is served once the finite holders release. A holder that carries its statement's holdings is a
  member of the maintenance tier there, judged and refused like a waiting statement. The
  writer's record of its queued growth leaves the moment its request leaves the queue
  (`NativeGrantGroupOptions.onLeave`: served, withdrawn or refused), before the drain goes on, so
  no stale record makes a request look blocked. The queue is read once per drain pass, whatever the
  number of waiting statements. A grant counts once by identity, whatever role names it: an
  owner's account that a queued holder's statement also keeps, or a grant one holder returns and
  another keeps, counts until the last holder that keeps it is served, never twice and never
  retired with the first (#71 r8 review P2; `memory/holder-grants-generated.test.ts` mixes the
  roles).
- A waiting statement whose inputs have not changed is not evaluated again (#71 r9). The drain
  still calls every waiting statement's report on each pass, but its parts are memoized:
  - a view builds its pin set once (`SnapshotImpl.pinSet`);
  - a pin set's union is kept under its space's version (`ViewPinSpace`: the reader registry's
    version, the engine's state-pin version and the resident epoch, `write/resident-epoch.ts`,
    each bumped on every change it covers). A reader hold's figure is kept only when it says it
    moves with the resident epoch alone (`holdUntilOlderClose(…, "resident")`, every engine hold);
    one read live (`"live"`, the default: a governor grant's held bytes) is read on every call, and
    while one is registered no union is kept (#71 r10 review P2: a grant grown behind a kept
    figure left a request waiting for room that could not come back);
  - under the R* order the knot check's result is kept while every input it reads is the same
    (`#knotInputs`, "Knots" below), in place of FIFO's per-statement bound memo (`BoundMemo`).

  - statements that lend one owner (the engine's writer holdings, one object for the engine's
    life) share one walk per pass, as statements that lend none do; with no holder queued and no
    grant named, such a statement's total is read directly (#71 r10).

  Test builds read every memoized figure again and throw on a difference
  (`MINNOW_VERIFY_CACHED_BYTES=1`, set for every Node Vitest suite and the regular browser build).
  They also walk each statement in full beside a shared walk or the direct total and throw on a
  different bound, on a kept bound's hit as on a miss (#71 r10 review P3: a hit returned before
  the full walk), and hold every owner's figure to its grants. Two browser lanes turn this off with
  the cached-byte checks, to keep checksum work out of their timings: the export benchmark and the
  owner-reopen bundles (`vite.library.config.ts`). Nothing else is verified there.

- Left out always: other statements' grants, evictable cache entries. Each is released by its
  own holder.

## Holder inventory

Every holder site of the engine (holder growth: `holdsCredit`) and how it reports what it keeps
while it waits. The kinds are `memory/holder-reports.test-support.ts`. Every suite runs with
`MINNOW_REQUIRE_HOLDER_REPORTS=1` (vitest.config.ts): there, holder growth that reports nothing
and does not say `nameless` (an external holder, or a test building one on purpose) is an
invariant error before it queues, so the whole suite proves each engine holder reports, whatever
the spelling of its site. The check runs on every entry point: queued, served at once
(`tryAdmit`), and served from a preparation's own credit (`checkHolderGrowth`, #71 r7). `testing/holder-inventory.test.ts` backs it with a source scan that fails
on a `holdsCredit:` site without a row here, and checks each row through the engine: the request
reports its kind and what the engine keeps (each byte once: a load's kept bytes beside the
permanent holdings fit in what is held), and, made to wait under pressure, a turn-less reader
queued beside it still has room. The writer's own work is probed outside a writing transaction:
inside one, under that pressure, an UPDATE beside the work's growth can fail with `ReadDeniedError`
(write-path read funding, R* PR 4). The servable-queue generator builds a queued holder of every
kind, the statement holder with a grant of its own and a pin inside the owner's account beside the
owner's queued work.

| Holder (label)                                                                                                                       | Site                         | Chain          | Keeps while it waits                                                                                                                                                                    | Reports (kind)                                                                                                                              | When served                                                                          | The bound counts                                                                                                                                                                                                                                                     |
| ------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------- | -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `write index range` (a statement-bound view's cursor: its `view`, `readOwn()`, `current()`)                                          | write/range-cursor.ts        | writer         | its statement's holdings: the query's grants, every live view's pin, the writer's holdings                                                                                              | `holdings` from `SnapshotImpl.holdings` (`StatementImpl.waitingHoldings`): held grants and a lent owner                                     | keeps its scratch until the cursor closes                                            | the statement's grants and pin until served, the writer by its one figure; the cursor itself is refused above its bound. A read snapshot's cursor never queues; every statement-bound view carries its statement's holdings (one without them is an invariant error) |
| `migration/identity`                                                                                                                 | owner/catalog-migration.ts   | writer         | its statement's holdings: the writer's, every live view's pin                                                                                                                           | `holdings` (`Statement.waitingHoldings`): held grants and a lent owner                                                                      | keeps its scan grant until the scan ends                                             | as the cursor                                                                                                                                                                                                                                                        |
| `alter/added-default`                                                                                                                | owner/added-default.ts       | writer         | its statement's holdings: the writer's, every live view's pin                                                                                                                           | `holdings` (`Statement.waitingHoldings`): held grants and a lent owner                                                                      | keeps its scratch until the default is evaluated                                     | as the cursor                                                                                                                                                                                                                                                        |
| `native root step`                                                                                                                   | owner/native-root-credits.ts | writer         | the root's retained base (its metadata, source, rules and parameters grants) and its statement's holdings                                                                               | `holdings` (the boundary's `holdings` plus the root's grants): held grants and a lent owner; inside a preparation it is forwarded unchanged | its growth moves into the root's grants                                              | the root's grants, the statement's, the writer by its figure                                                                                                                                                                                                         |
| `complete grow …` (the writer's own work: a flush's, a merge's)                                                                      | write/credits.ts `#growTo`   | writer         | the writer's accounts                                                                                                                                                                   | `owner` (`writerHoldings`) and `returns` (each account above its floor): owner work                                                         | returns what `returns` names                                                         | the owner once by its figure, what each served job returns                                                                                                                                                                                                           |
| `complete grow …` (a statement's step; in native command mode its step grows as owner work, bounded by the native compound precheck) | write/credits.ts `#growTo`   | writer         | the statement's holdings (the executing query's, with the writer's lent)                                                                                                                | `holdings`: held grants and a lent owner                                                                                                    | keeps what it grows                                                                  | as the cursor                                                                                                                                                                                                                                                        |
| `write owner minimum` (open with owner holdings)                                                                                     | write/credits.ts `open`      | writer at open | the owner's permanent holdings (scratch control); inside an import's reopen, the import's funding too                                                                                   | `holdings` naming the import's funding inside its reopen (held grants), else nothing: permanent only; its precheck counts that funding      | keeps its minimum for the path's life                                                | permanent holdings, as every bound does, and the funding named                                                                                                                                                                                                       |
| `portable snapshot load` (with retained input)                                                                                       | write/snapshot-load.ts       | owner          | its retained input, outside any grant it names, less the owner's spill credit (a registered permanent holding)                                                                          | `holdings` with `retainedInput` = the retained bytes (in no owner): kept bytes                                                              | keeps its step until the load ends                                                   | the retained bytes until served                                                                                                                                                                                                                                      |
| `shared scratch control`                                                                                                             | owner/native-boot.ts         | owner          | the open write path's holdings                                                                                                                                                          | `holdings` with the writer lent: held grants and a lent owner                                                                               | permanent once served                                                                | the writer by its figure                                                                                                                                                                                                                                             |
| `owner startup`                                                                                                                      | owner/native-boot.ts         | owner          | the owner's scratch control (a permanent holding) and the import's funding (transport, spool credit) during reopen                                                                      | `holdings` naming the import's funding inside its reopen (held grants), else nothing: permanent only                                        | released after open                                                                  | permanent holdings and the funding named                                                                                                                                                                                                                             |
| `snapshot publication check`                                                                                                         | owner/native-boot.ts         | owner          | the import's funding (transport, spool credit) and the owner's startup grant; at the publish attempt the load's grant too; the space's retained bytes and fixed cache outside any grant | `holdings` naming those (held grants, with `retainedInput`)                                                                                 | released after the baseline read; again on the acknowledgement, or before the reopen | what it names                                                                                                                                                                                                                                                        |

`exec/preparation.ts` forwards its caller's holder growth (its report included) and adds its
statement's holdings (`besides`) only to a request that names no `holdings` of its own: an
admission, or holder growth that reports `returns`, `owner` or `nameless`. Holder growth that
reports nothing at all is forwarded as it is, so test builds refuse it (#71 r6 P3).

An import's reopen holds what the import still holds through both of its waits (`owner
startup`, then `write owner minimum`); both name it and the minimum's precheck counts it, so a
reopen that cannot fit beside it is refused at once (#71 r6 P1). What that is depends on how far
the import got:

- **It failed before its spool finished:** it first closes its spool copy and source credit (both
  work grants) and ends its input, so its transport keeps only its control. A recovery after an
  early failure then fits where the old owner did (#71 r8 review P3: the transport and work
  grants start at about 1 MiB, 1.1 MiB and 1 KiB; the reopen's checks see 1 KiB, 0 and 0).
- **Its spool finished:** the spool holds its copy and source credit until the reopen ends.

The root-slot reads that decide an import's outcome are funded like any other reopen memory (#71 r8
review P2), for the most a slot holds, torn or not (`ROOT_SLOT_MAX_BYTES`: 1 MiB of root beyond
`ROOT_SLOT_OVERHEAD`, every adapter's limit; lead ruling 2026-11-30: a torn slot has no decoded
root to size from). Once the old path has closed, a `snapshot publication check` grant of that size
is admitted as owner work beside the import's own funding, which it reports (`holdsCredit`,
`holdings`): a cap too small for it refuses the import there, typed, and it never queues behind an
admission that waits for the import's own grants (#71 r9 review P1 2). It funds the baseline read
and is released. It is taken again just before the root is published
(`SnapshotLoadOptions.beforePublish`), the same way and now beside the load's own grant too: it
waits while what the import keeps stays held, served before ordinary admissions, and a bound that
can never hold it refuses the import there, before publication, typed. The load reports it among
what it keeps (P1 3), and it is released on the acknowledgement. When the acknowledgement is lost, the slots are read at once, inside it, and it
is released before the reopen. So the common path holds it only for the reads, and every slot read
stays inside the cap.

Cancellation ends a reopen wait, never an admission that fits (`waitOnly`, `AdmitOptions.endsWaitOnly`;
lead ruling 2026-11-30). The governor decides at the moment the abort arrives, with no timer:

- an admission that fits when it is made is served, even if the signal has already aborted;
- one served before the abort arrives is kept;
- one still queued when it arrives is withdrawn with the caller's reason.

What the caller gets is decided by one function (`owner/snapshot-import-outcome.ts` `importAnswer`; #71 r10
review P1 1), which every fault after the root write was called reaches: the load's, the
cleanup's and the reopen's. It decides from how far publication got (#71 r9 review P1 1, P2):
never attempted (the old database stands; nothing is read), acknowledged (durable,
storage/contract.ts guarantee 1; nothing is read), or attempted without an acknowledgement (which
may be lost after a durable write). The marks are set at the store's own boundary, immediately
around its root write (`PublishChange.durableWrite`; #71 r10 review P1 2: set around the space's
whole publish, a metadata fault before the write read as an attempt, one after it as
unacknowledged). After an attempt, the reopened store's identity decides, else the root slots: one
readable slot holding a newer sequence than the one read before the load proves publication,
whatever the other does (#71 r10 review P2); both read and neither newer, it did not. This holds
whatever ended the reopen (withdrawn by the cancellation, refused for memory, or a storage fault)
and when the cleanup failed:

- **Unchanged (nothing published):** the import rejects with the caller's own abort reason when it
  cancelled, else with the memory refusal. The old data stays. The owner keeps serving it when
  the reopen fits at once; otherwise it steps down unopened. The next call on a bare connection then
  fails with `OwnerUnreachableError` (`MINNOW_OWNER_UNREACHABLE`), whose message says to reconnect.
  Reconnecting starts a new owner over the old database (`testing/import-step-down-host.test.ts`);
  the database in the page does that by itself (`testing/page-recovery.test.ts`).
- **Advanced (published):** the import succeeds when the reopen fits and the cleanup finished.
  Otherwise it ends at once with `ImportPublishedError` (SQLSTATE 40003), and a fresh open sees it;
  the reopen's or the cleanup's fault is its `cause` (#71 r10 review P1 1: a cleanup fault was
  answered bare).
- **Unknown (the deciding read failed):** the import rejects with `ImportOutcomeUnknownError`
  (SQLSTATE 40003, `MINNOW_IMPORT_OUTCOME_UNKNOWN`), whose `cause` is the fault that prevented the
  decision, even when the reopen failed too (#71 r10 review). Its message says that opening the
  database again shows which database is live (#71 r8 review P1, #71 r9 review P1 1).

A caller that cancelled where the old database is shown to stand gets its own reason, whatever
else failed, the reopen among them (#71 r8 review P2, #71 r10 review P2). Otherwise an import
that attempted to publish answers `ImportNotPublishedError` (code `MINNOW_IMPORT_NOT_PUBLISHED`,
SQLSTATE 58030 or its cause's), the store's fault that stopped the publish as its `cause` (lead
ruling 2026-12-01, #71 r11 review P2), a reopen that failed too beside it (`reopenError`, #71 r12
review P3: it took the cause's place), and one that never attempted answers the fault itself: a bare storage error from an
import means no publish was attempted, and the old database stands (`testing/import-outcome-decider.test.ts`, `testing/snapshot-import-matrix.test.ts`,
`testing/snapshot-import-abort-steps.test.ts`). A fault in the reopen or the cleanup leaves the
owner stepping down.

Spill and recovery queue no holder growth of their own: spill draws on its scratch control,
recovery runs inside the write owner minimum. An external holder that reports nothing
("nameless") is counted conservatively, as above.

An execution's fixed buffers, a preparation restart's credit, and every admission a preparation
makes while it holds nothing (a source recipe, parameter or read-step sizing, a dictionary probe,
an index lookup window: exec/preparation.ts `besides`) carry their statement's holdings
(`NativeGrantGroupOptions.holdings`), in the queue the caller names (holder growth stays holder
growth); an optional probe refused that way falls back to its scan, and the governor checks every queued group
against that value on every drain, wherever it sits in its queue, starting with the drain that
queues it (before any wait). There the statement's own spillable grants count nothing: their
reclaim is not asked yet. At the head of its queue, once the reclaim requests that drain made
have completed, it is checked against all its holdings, so the statement's and the writer's
idle credit is returned first. Behind holder growth that waits after asking every grant,
it asks its own spillable grants without being served (`Governor.#askBehindHolders`): they would
otherwise count as coming back while nobody asks them, and the two would wait for each other. A group above its value is refused with 53200; groups within
it keep their FIFO order. The writer wakes the queue when its own work ends; its holdings are
then exact, and a group above them is refused instead of waiting forever. Work queued behind
the statement's turn (a recycle waiting for the writer slot) frees nothing for it and does not
count as the writer's own work. Anything at or below it waits and is served once the
finite holders release (`testing/servable-beside-writer.test.ts` checks both sides: the value is
served, one byte more is refused). A queued admission asks a holder whose reclaim is asynchronous
once, so asks that free nothing do not loop; an owner's wake (`release(0)`, the writer's
`notifyReclaimable` after a publication) makes every queued admission ask its reclaimers once
more, since what they keep may now be covered and droppable. An idle writer then holds exactly
its registered lifetime holding, so `usableCapacity` needs no other subtraction: its other
allocations (covered FTS mutation entries, row arenas) are finite and reclaim returns them.
A preparation restart doubles its credit only when the doubled
credit is admissible at once; otherwise it waits for its measured need alone.

An insert step charges the memtable what it allocates, before it allocates it
(write/transaction.ts `#stepCharge`, checked by `testing/memtable-charge-census.test.ts`):
per-row metadata, and for rows into chunks the live memtable already has, their arenas' growth
(with the resize overlap when a step resizes an arena twice) and the chunk's lazy arrays;
otherwise what the step opens plus the larger of twice its input and the live arenas' growth.
A fresh chunk's charge includes what its rows may make it widen (an integer's int64 array, a
decimal's int128 array and specials). It is recomputed after relief, since a freeze changes the
memtable the rows reach. When the governor has no free memory left, the write path funds it from
its own idle commit and merge credit before relief. When relief cannot free enough, the step
waits for the rest as an ordinary admission carrying its statement's holdings
(`Statement.waitHoldings`, registered by the executing query, and its cancellation): refused with
53200 only when it could never be served beside them, otherwise served once another
connection's finite holdings release, never refused part way. While it waits, the row credit it
already holds stays (`WriteCredits.holdRowsWhileWaiting`, a floor like a prepared step's): the
governor's reclaim for that very admission would otherwise return it, and the step would ask
again forever. That floor is the step's hold, from `admit` to its last allocation
(`EngineHooks.stepStored`, called once the step has stored its rows or failed), not only while it
waits: the drain that serves the wait may serve a request queued behind it in the same pass, and
that request's reclaim took back the rows just granted, so the step was refused part way (53200,
"0 available") although it completes alone (R* PR 3a). While relief runs, the hold covers only
the idle row credit already held: the full need would count beside the memtable relief flushes in
the writer's minimum, and that flush's metadata growth would be refused as above the cap, failing
the write path. The full need is held in the same turn as the check that finds the step's rows
fit, before any queued admission can be served. `admit` holds it again after relief or a wait only
when a state was published since (the need reads the live memtable), so a step funded at once
evaluates it once (#89 r5: every 1-row step evaluated it twice). The hold, the need's record and
the pins belong to one step, from its `admit` to its `stepStored`, both named by the caller's
token: a statement rolled back while its step waited (at any await, without an abort) leaves that
step's admission running, and once served it transfers nothing, holds nothing and ends nothing of
the next step's; it fails with its ended statement's error. Keyed by the published state alone,
it used and ended the next step's hold, and that step was refused 53200 where it is written alone
(#89 r6 review P2-2). It includes the state pins the step's memtable
freezes may still reserve (its rollback reserve, the new state's pin), two per memtable it may
open, `2 × ceil(rows ÷ memtableRows)`: an upper bound, met in 479 of 604 instrumented steps, and
held from `admit` whether or not a freeze comes. So the smallest cap a step is written at alone
rises by about that many pins of 346 bytes over charging them as freezes happen (#89 r4 review
P3-3: 791 bytes for one 8 MiB row, 3,165 bytes for 8 × 1 MiB rows over 2-row memtables; R* PR 3b's
exact charge removes it). When the metadata account cannot grow for one past a queued admission, that pin's credit
moves from the hold to the metadata account, and the hold keeps its floor less the pin (the rows
the step already appended are in that floor). Only a freeze's own charges spend these pins. A
freeze's pin neither the metadata account nor the hold can fund is refused 53200, before the
step's effect, as is one charged before any hold (an `UPDATE`'s delete half opening a memtable for
its tombstones; #89 r4 review P2-3, an untyped `ParseBudgetError` before). So is relief's freeze
of the largest live memtables to make room for a step's rows (#89 r4 review P2-2): refused, the
memtable stays live and the old state published, and the refusal is relief's "not enough freed",
so the step waits for its rows in the governor, and is written or refused 53200 there. A refused
pin stops the freezing, not the relief: a memtable frozen before it is staged and flushed as usual,
and the refusal counts only when that did not make room (#89 r6 review P2-1: thrown at once, the
frozen memtable had no flush, and the step waited for memory its own flush would free). Relief
freezes the two largest live memtables per attempt and goes on, past its first 8 attempts, while
an attempt froze something; each such attempt freezes a non-empty live memtable, so it ends
(#89 r8 review P2-1: stopped after 8, a step whose room was spread over 40 memtables of 128 KiB
waited in the governor for memory relief would free). The
freezes outside a statement's write keep their untyped refusal: `begin`'s freeze of blocking
tails, a staged commit's tail freeze after its log append (a refusal there is not the
statement's), recycling, and discarding staged rows (R* PR 3b). A wait refreshes the
hold each round, and holds the full need in the turn that finds it fits. The step's hold, and the
hold it keeps after moving a pin, never set the row floor above what the row account holds (#89
r3 review P2-2); a wait's round holds the whole need while it waits, as before, and a command's
row reservation (`reserveCommandRows`) keeps its own floor: the rule covers the step's hold and its
pin moves only. One
floor stands at a time, the newest hold's: a release clears it only while it is still that hold,
by identity. A transaction reserves one state
pin for each undo it records that republishes the writer's state (a memtable freeze, a table it
created, a table it staged), funded before the step that records it, so a rollback never needs
memory, whatever snapshots keep the states it replaces. A step that would wait for a running
flush before its metadata grows ends that wait when the flush queues growth of its own (it may
need memory the statement holds) or the statement is cancelled; its metadata growth then
carries the statement's holdings.

The write path's memtable refusal (`MemtableMemoryError`) is internal: a statement's write call
reports it as this same `MemoryAdmissionError` (label `write path memtable`, naming the whole
charge). It is raised before the memtable allocation it refused, so the failed statement rolls
back with nothing written.

In test builds, `Governor.stallAfterMs` turns a wait with no progress into a
`GovernorStallError`. Its report names every byte `usedBytes` counts: each grant holder, each
registered cache with the bytes it holds (caches name themselves with `EvictableCache.label`),
the registered lifetime holdings (which lie inside those grants and caches), and any
unattributed remainder, which is zero unless the accounting is broken.

A loop that never yields is invisible to that timer. In test builds (`MINNOW_RETRY_GUARD`, set for
every Vitest suite and browser lane; `memory/retry-guard.ts`) each memory retry loop counts its
rounds without progress and throws `RetrySpinError` past the limit (64). It is for loops that
spin in microtasks, which the timer-based stall guard cannot see: a round counts only if no
macrotask (a timer, I/O) ran since the loop's previous round (`macrotaskEpoch`, advanced by a
timer the guard arms), so a loop that waits on real work is left to the stall guard. With the
guard off (every shipped build) the epoch is a constant: no timer is armed and no work done; on,
the timer is unreferenced, so it never delays a process's exit. Where a
loop can measure its progress (credit funded, a requested size), a round that raises it above
every earlier one starts the count again (`RetryGuard.round`). `RetrySpinError` is an invariant failure: no handler retries or recovers from it, and a
background merge that meets one fails the write path with it. The guarded loops:

- the governor's drain (a round that serves, refuses and withdraws nothing);
- the write step's row wait, the owner's growth (`WriteCredits.#growTo`), its merge credit and
  commit preparation;
- native stabilization (the step boundary's version retry, `#stabilizeNativeStepOnce`, the native
  root's open and funding);
- the metadata budget's retry and the native trigger preparation's;
- cursor and sizing retries (the write index range cursor, read-step sizing, prefix image
  sources, native defaults);
- a query's preparation restarts.

A loop that waits on real tasks (`ByteBudget`'s grow fallback) is left to the stall guard, and so
is the space's background reclaim, whose rounds each do reclaim work that others' writes request.

Memory refusals carry `code: "MINNOW_MEMORY_ADMISSION"`, SQLSTATE `53200`, and a
`cause` with `requestedBytes` and `admittedBytes`. The message names the cause: a minimum above
what the cap admits "needs a minimum above the cap: plan smaller batches"; one within it refused
beside the registered lifetime holdings (on entry, queued, or a knot of one, which cannot be served
even once every other waiting statement has finished, when it would fit without them) "needs memory
held for good beside it", the engine's own holdings included; a knot of one that would not fit
without them either "needs memory its own statement keeps beside it: plan smaller batches" (#89 r7
review P3-3: a 2 MiB shortfall beside 4 KiB held for good was told "held for good"); a knot of
several waiting statements "needs memory other waiting statements keep" (#89 r4 review P3-1: a 1.7 MB write step at a 32 MiB cap was told to plan smaller
batches beside a reader holding for good; #89 r6 review P3-1: every refusal then said "other
sessions hold for good", the write path's own lifetime holding counted as another session's). A
statement's unique or foreign-key check at its end, the parent side's included, refused a read
"was refused memory for its read", with what the governor had free above its reserve then (#89 r8
review P3-2: a constant "0 available") (#89 r4 review P2-2; it named other sessions whatever held the
memory, #89 r7 review P3-2); only the check's reads: a cascade's or SET NULL's child write keeps its own refusal (#89 r6 review P3-3). A private progress step larger
than its admitted lane raises the same error before allocating or waiting; it
does not consume the lane or hide a still-active-loan ownership violation.
This structured refusal does not repair an underestimated minimum. Sorts retain
one physical copy of each proven direct-column alias and restore logical columns
after sorting, following bindings through nested projections (including aggregate
packing's restoration projection). This avoids funding repeated spill payloads
for unchanged values. Result admission still counts every delivered logical field;
the sink gives each client-visible alias independent mutable buffers. Its transfer
list and wide-coefficient accounting count each backing allocation once. No buffer is
shared with a producer, another logical field or another frame. Computed values and new producer rows
stay distinct; this recipe does not infer equality or reassociate expressions.

The int8 key-growth bound follows its own half-full rehash threshold, including
old/new table overlap, rather than the int4 table's three-quarter threshold.
A hash transition charges its complete prepared peak before yielding. Its unused
credit stays owned while emission or updates are suspended, so reclaim cannot
shrink the funded step. Buffer allocation consumes that charge once; the next
boundary releases any unused credit before asking for growth, and close releases
it on cancellation. Other unused optional capacity remains reclaimable.

Aggregate result progress follows the row actually delivered. Fixed aggregate results such as
COUNT do not inherit discarded TEXT inputs or unreturned grouping keys. Reachable
CASE/COALESCE/NULLIF outputs retain their own width provenance; unknown expanding
producers keep the complete fallback recipe. The sink's one-row retry uses exact
arenas (`targetBytes=0`), one field's initial-buffer overlap, and frame metadata,
counting each delivered alias once. A known complete row is ordinary result
minimum credit, so copying it cannot grow while its own progress reservation sits
unused. Explicit result-owned checkpoint envelopes
continue to take precedence. This refines the existing recipe only when tighter; plain or expanding expression
delivery keeps its existing recipe. Source result widths need an extra metadata pass only
when the ordinary complete minimum exceeds the cap.

Before refusing that minimum, an unfiltered scan can retry its sizing and execution
at one row per step. Directories, dictionary and encoded-page overlap stay charged;
only large decoded payloads switch from an interval sum to a per-row maximum. The
same row bound reaches TableScan and survives in the aggregate continuation's
scalar width facts. Only an actually over-cap chosen strategy selects this retry;
dormant external helpers cannot inflate that decision. Value facts are measured
per referenced column, excluding whole dictionary/codebook costs, and include
the reader’s value-byte bound: a small progress
floor alone does not bound a wide inline or dictionary cell. No producer is opened
during this decision. Reduced result
credit returns to shared admission without increasing this execution's speculative
operator-growth target: allocation denial still selects the existing split/spill
path. This growth policy holds no reservation, cannot block another execution,
and never removes a funded minimum or progress lane.

An executor first sizes the widest reachable scan step, including encoded leases,
decoded pages, dictionaries, directories and decode overlap. It adds every active
operator's fixed buffers, each breaker's private progress space, parameter storage, and
one result frame. A zero LIMIT validates its bounds and parameters without opening its
input. The entire minimum is one FIFO admission (`includesProgress: true`). Waiting
admission owns no partial input, result or operator reservation. Metadata sizing attempts
are separate complete admissions: all readers and holds close before a bigger attempt
waits. Optional late-sort recipes keep the generic recipe when their minimum will not fit.

`ReadStep` serializes bounded I/O inside the execution's private read credit. It moves a
completed lease's charge into the source's admitted resident-page budget before returning
it. Transfer charges the destination before freeing the I/O account, so resize/transfer
overlap stays counted. This move does not copy bytes. A source budget cannot grow into
shared headroom for pinned pages. At each downstream push, no pending read or I/O-backed
lease may remain. Resident page leases can remain only in the separately admitted source
budget; consumed values and retired group metadata are released as the scan advances.

Each parameter, read, operator, progress and result phase gets a named native grant.
Queued admission uses `admitGroup` for the entire minimum. R6's uncontended path
first `tryAdmit`s a total that fits ordinary capacity, creates zero-sized native grants and uses
`transferCredit` to divide **idle** ordinary credit before any buffer is allocated.
If any part cannot be installed synchronously, every part and the temporary total
are closed before entering the native FIFO group wait. A partial split never crosses
a wait or lets another execution observe unowned capacity. Complete minima that need
private progress capacity use `admitGroup` directly. The private-progress flag belongs
to the group contract; ordinary `admit`/`tryAdmit` keep their reserve boundary. Each
independent sizing scratch reservation is a one-part private group, returned before
an execution or larger scratch attempt waits.

`ReservedGrant` protects each phase's admitted minimum. Its fixed and progress accounts
are native grants, separate from spillable growth. It returns those accounts only when
the phase's buffers close; result frames and retained source leases can outlive the
producer. Allocation never waits: data-dependent state spills or runs at its minimum.
Breakers and the result sink borrow from their own `StepLoans` credit, including unused
fixed space, rather than queueing for the owner's shared reserve. A local loan must be
freed and repaid before the next local loan. The read lease's ownership conversion is
separate: its destination is charged before its I/O allocation is freed. `transferCredit`
is never used on a live lease or loan-backed charge. There is no owner-level restart or
spill service that can rescue a cycle involving pinned inputs.

## Admission order (R*)

Below loans and reads, three tiers (the admission-ordering council's design R*, 2026-11-24):

1. **Maintenance** (holder growth, `holdsCredit`): the owner's own progress (a flush's, a
   merge's, a native step's). Served before any statement request, and scanned: growth that fits
   is served though earlier growth waits.
2. **Session**: requests of statements that keep credit while they wait: their holdings keep
   more than nothing (own grants, a snapshot's pins, the writer's holdings while their
   transaction holds the turn). A request moves here from the admissions when its statement comes
   to keep credit (a drop its snapshot is older than). Scanned, and served before new admissions,
   so no statement waits behind a request that waits for the credit it keeps (the hang where
   session A's next statement queued behind B, and B waited for A's rows). Every entry point of a
   session that keeps credit carries its holdings: executor buffers and preparation, the write
   path's row waits, the native root (`openRootCredits`), owner inspection (`EXPLAIN`,
   `describeCatalog` through `EngineSession.waitHoldings`). The drain moves a request here only
   once the maintenance tier is empty; the safety order judges one that keeps credit as this
   tier wherever it is still queued, as the drain will serve it (#77 r3 review finding 1: judged
   after every session member, it was refused 53200 although the drain served everyone;
   `memory/tier-promotion.test.ts`).
3. **Admissions**: requests of statements that keep nothing. FIFO.

**Knots** (`Governor.#breakKnots`): the safety order (a banker's) runs over every waiting
statement and the maintenance tier together, tiers in serving order, from the state they could
reach (every finite holder released). What it never reaches is a knot no release can untie: each
member waits for credit another keeps. Its youngest member is refused with 53200, and the order
runs again. One member alone is the single-request bound above; two read-only transactions or a
writer and a reader each keeping what the other needs are the knots it breaks. Pins several
statements share are counted once (`WaitingHoldings.pins`, `Snapshot.pins`). Each grant counts once,
whatever role names it (#71 r9): a member holds what its statement keeps and what its own work
names in `returns` beyond its own lent owner's accounts; an owner's figure leaves out any of its
grants a live member holds (a statement's own grant an owner lists, the #77 r3 review's finding
10); a queued job holds what it names that no member and no live owner holds.

Only a member of the knot is refused, never a bystander that waits behind it: a request of a
lower tier, a chain of requests hanging off the knot, or one that needs only the credit of a
member whose transaction ends once that member is refused. The governor finds a minimal knot
(`#knotCore`): starting from every blocked request, youngest first, it drops each one whose
going still leaves a knot among the rest (with every request that is not blocked); what remains
is a core no smaller set forms, and its youngest member is refused
(`memory/knot-bystander.test.ts`, `memory/knot-chain.test.ts`; generated over three and four
waiters and queued maintenance in `memory/knot-generated.test.ts`, whose oracle checks the law
itself: no refused statement would have been served once the other refusals were applied, and
no younger waiter's going would have untied the knot instead). The check runs only on a drain
pass that served nothing, at most one run of the order per blocked request. The order keeps
what the waiting statements keep as running totals, and judges each sweep against the state at
the sweep's start (a member leaving only lowers it, by `LentHoldings.retained`'s contract), so one
run reads each union once per sweep, not once per member leaving (#77 r3 review: 450 µs per drain
with 100 waiters; the same fixpoint). When every member and job fits beside everything kept at
once, there is no knot in any order and the check stops there. The order's outcome depends only
on its inputs (each member's request, demand, grants and what they hold and lend, what its work
names in `returns`, its pin set by identity with its space's version, each queued job's size,
returns and owner, each owner's grants, pin space and figure at the pins in it and at 0, each
union of pins, the permanent holdings), never on what finite holders hold: a drain whose inputs
are those of the last check that found no knot skips the order (`Governor.#knotInputs`;
`memory/knot-cache.test.ts` forms a knot through each input alone). Two inputs stand for more
than they read:

- A space's version (`PinSpace.version`) changes whenever any union of its sets may: with each
  member's set by identity, it stands for the union of every subset the order reads as members
  leave (#77 r3 review finding 5: a change in overlap alone, every set's own union and the whole
  kept, left a cached "no knot", a stall). The engine's `ViewPinSpace` gives one: the reader
  registry's version, the state-pin version and the resident epoch, which every resident figure a
  hold or a state reports moves (#77 r2 review P1: without the epoch, a hold that grew left the
  ledger's union low and a knot unrefused; `testing/resident-version.test.ts`); never equal (NaN)
  while a hold's figure is read live. A space without one is never cached
  (`memory/knot-generated.test.ts` changes an overlap after queueing).
- An owner's figure is read at 0 and at all the pins in it: by `LentHoldings.retained`'s contract
  (constant, or `max(0, A − pinned)`) those decide it at every other pin, as the engine's writer
  figure is.

The cache and the order's shortcuts are also checked mechanically: in test builds
(`MINNOW_VERIFY_KNOT_CACHE=1`, set for every suite by vitest.config.ts, and the browser lanes'
define) every hit, and every check that finds no knot, also runs the whole order read eagerly (the
state read again after every member that leaves, no all-fit stop) and throws
`KnotCacheInvariantError` if it finds a knot the cache or a shortcut skipped
(`memory/knot-cache-verify.test.ts` builds a figure that changes only at an unread value, and one
that breaks the contract outright). A drain with
nothing queued returns at once, so the write path's releases cost what they did before the R*
order. A drain with waiting statements still reads every one of them; how often an input changes
depends on the workload (the review's multi-session workload: 160–280 checks a second, about 15%
misses), so the miss path is not only a benchmark's shape.

**Per-member reuse** (`KnotLedger`, #77 r4). Before the key is built, the check asks the common
question directly: does every job and every member fit beside everything all of them keep at
once? Then nothing is blocked, in any order. What each member keeps (its kept grants, pin set,
figure pin, retained input, lent owner and tier) is kept across drains by identity, and a member
whose inputs are the same as at the last check is not read into the totals again; one that
changed is taken out and added again, and one that left is taken out. Values are read at every
check: each kept grant's held and loaned bytes, each pin space's union (again only when its
members or its `PinSpace.version` changed, or it has no version), and each owner's figure. A
callback that changes a queue while the ledger is read (an owner's figure that cancels work)
voids its answer, and the order decides. The ledger lets go of every member once nothing waits,
including when the last waiter leaves by cancellation or refusal and the drain returns at once
(#77 r2 review P3, `memory/ledger-lifetime.test.ts`). A write transaction's statement reports the
same pin set while its views are the same, so its part is reused too
(`testing/statement-pin-identity.test.ts`).

**The rest** (#77 r2 review P2). When not everyone fits at once, the members that fit beside
everything all of them keep, and that the order may serve before the others (no member left to
judge in a tier before theirs, and, beyond the maintenance tier, no job that does not fit), are
served first: each fits after anyone leaves, a member leaving only lowering the state. The order
then runs over the rest alone, usually a member or two (`Governor.#rest`). Only when the rest is
blocked do the key and the whole order run as above. Test builds check every
answer the ledger gives: the order's own opening state must equal the ledger's
(`StaleKnotLedgerError`), and the order read eagerly must find no knot
(`memory/knot-ledger.test.ts` changes one member's grant, pin set, space version or retained
input until a knot forms).

**Running work** (per-work release). The owner's work that is served and running (a merge
holding its credit, a flush writing its groups) is finite: it ends and returns what it holds.
The write path reports how much of it runs beyond the work whose growth is queued
(`WriteCredits.bindRunningWork`). While any runs, the owner's queued growth returns nothing it is
credited for, and what the writer lends a statement holding its turn counts as returning, so a
request beside it waits rather than being refused for credit that work will return. The end of
that work wakes the queue even while the writer stays busy (its queued growth keeps it so), and
every bound beside it is decided again, exactly: served, or refused with 53200. A request that
completes alone at a cap therefore completes beside finite holders. The count misses a merge
waiting for its credit (before it runs) beside a flush writing its groups; there the writer's
holdings count as staying, and the request is refused at once rather than left to wait
(`testing/rstar-running-work.test.ts` holds both cases).

**Bounded fairness.** Two bounds, each for a request that does not need the session tier's credit
(it fits beside everything waiting session requests keep: each grant once and pins by identity as
one union per space, as the safety order counts them, and each lent owner once by all it holds
beyond its lifetime holdings and the pins in it). The owner's own figure (`LentHoldings.retained`)
is not enough here. It is never more than stays, so it may be far less: with it, a query that
waited for a transaction's end went before that transaction's next step, and both waited for good:

- The admissions head goes first, alone, once the session tier has been served past it
  `SESSION_BYPASS_LIMIT` times (#77 r3 review findings 3 and 9: a pin every session waiter kept
  was counted once per waiter, and the whole admissions queue went ahead, not the head).
- The oldest session request goes first once younger session requests have been served past it
  `SESSION_BYPASS_LIMIT` times (aging, #77 r3 review finding 4: an 8 MiB request waited while 585
  small steps were served). Until it is served, nothing younger of the session tier is.

One drain pass serves at most one step of each session, so each is served once at most the limit
plus one step per session was served past it. An open transaction's steps are never held back for
a request that waits for its end (`memory/rstar-fairness-generated.test.ts`). A request
that does need the session tier's credit waits for those sessions to end; never the reverse,
which would be the hang again.

And once `WRITER_TURN_LIMIT` writer turns have completed while the same statement request waited
longest, credit-free writers (a new transaction, an autocommit write) wait at the turnstile before
the writer turn (`Governor.turnstile`, `WritePath.begin`): the writer goes idle and its idle reclaim
may return what the request needs. When the writer has gone idle (a turn ended with no writer, and
no maintenance, waiting for the slot) and the request still cannot be served, another batch of
turns goes. The request the turnstile waits for is the oldest waiting statement request, of the
session tier or the admissions (a real query's prepared grants put it in the session tier). Every
end of a turn of the writer slot is reported, a writer's, a cancelled `begin`'s and maintenance's
(a log recycle) alike: every place that frees the slot ends the turn (`WritePathImpl.#endTurn`;
#77 r3 review P1: a recycle freed it silently, and new writers stayed at the turnstile behind an
unrelated read, `testing/turnstile-recycle.test.ts`). A writer at the turnstile holds nothing, so no
request waits on it; one that keeps credit while it waits for the turn (ROLLBACK TO restoring a
read-write transaction holds its read pin: `BeginOptions.holdsCredit`) skips it.

`memory/rstar-ordering.test.ts` holds the laws over real queued requests;
`testing/rstar-sessions-generated.test.ts` runs them over SQL sessions on a real owner (A keeps
credit, B's wide read is observed queued, A's next read, write, trigger write or EXPLAIN must
complete as it does alone).

## Liveness argument

Assuming every source supplies a bound that remains valid across publication, the memory
wait graph has no edge from one admitted execution to another execution's
minimum or pinned leases. Admission waits FIFO while holding nothing. Once admitted,
every active operator, its next bounded read, and downstream's next bounded step already
have space. A source either releases progress-backed leases or moves them to its admitted
resident-page charge before downstream can ask for memory. Growth does not wait for
unreclaimable space: it spills or continues within the minimum. Thus two executions can
each retain half the cap in resident leases and still take their own next step without
acquiring any byte from the other. They cannot form the proposed hold-and-wait cycle.

Cache eviction precedes spill requests. Cooperative callbacks are serialized per holder;
waiting for a callback is permitted only for reclaimable state, never its protected
minimum. Returning an unused amount of zero does not restart the governor drain.
Result-credit waits depend on the consumer returning owned frames, not on another
execution allocating memory. I/O waits depend on the storage operation settling, not on
another execution's grant. Those external progress assumptions are necessary: a consumer
that never returns credit, or storage that never settles, can still stop its execution.

Cancellation wakes queued admission and read callers immediately. An aborted in-flight
read keeps its private lane until it drains and releases a late lease; cleanup waits for
that lane before returning the execution's reservation. Task pacing uses the shared
`next/task.ts` clock; no read step starts an operator-local slice.

## Waiting for the caller

The consumer a result-credit wait depends on can be outside the engine: a cursor's frames come
back only as its caller reads them, and a caller may never read again while it waits for a write
it issued inside the loop. Such a stream reports itself (`ResultStream.pacedByCaller`, set by the
owner server for every unbuffered stream). While its producer waits for a frame release (in
`ResultChannel.ready()` or `ResultChannel.waitForRelease`, which `ResultSink` uses for its credit
and progress-loan waits) or it has ended with frames not yet returned, the execution registers
`MemoryGovernor.waitForCaller(holdings)`: its waiting grants, result grant and snapshot pins.

The governor counts those holdings as staying, like `pinnedCacheBytes`: no engine progress frees
them. `#bank`, `#allFit`, `#needsSession` and `#knotInputs` see the grants and the pin sets (pin
sets join the per-space unions as pseudo-members, so older row versions a cursor's snapshot still
pins are counted once). The quiet watch ignores parked grants, so a write that waits beside a
cursor is not kept alive by the cursor's quiet. A request that cannot fit beside them is refused
at once (`overCap: false`, retryable: "open cursors keep until they are read") instead
of waiting for the 30 s abandoned-stream sweep, or forever while the client holds liveness; the
cursor itself is untouched. `callerHeldBytes` reports the parked total.

So a cursor is sized to hold little (`exec/plan.ts`, `endsByItself` false). It keeps the recent rows
of its snapshot (`retryResidentSources`; cursors over one table share them) instead of room to read
their pages should they be flushed: about 25 MB for each cursor. Its read-ahead window is 1/128 of
the cap. Where that is less than 1 MiB, which saves no reads, the first open cursor that reads every column has 1 MiB (none
under a 64 MiB cap) and the others have none. It needs nothing back later: it goes on with what it holds
(`testing/parked-cursor-memory.test.ts`). It keeps the rows before it is sized, and still reads
ordinary batches (`QueryRuntime.fullBatches`): the smaller batches of kept rows are for a statement
that is short of memory.

While a write step waits for rows, the rows that a snapshot keeps in the writer's row account are
counted once, as the snapshot's (`WritePathImpl.#returningRowBytes`). When it closes, they are the
row account's free credit, and the step asks again for what it still lacks
(`testing/refusal-label-beside-cursor.test.ts`, `write/row-wait.test.ts`).

A read whose `nextval` waits for the writing transaction to end (it restarted the sequence:
`SequenceAccess.waitsForTransaction`) reports itself the same way for that wait
(`Execution.callerHoldings`): the transaction may not wait for memory that comes back only after it.

Owner work is no member of a knot, but a statement can wait for it: every writer growth an
executing statement awaits is admitted with `statementWaits`. That is its commit's preparation
(`write/credits.ts` `prepareCommit`) and its metadata minimum, rows, catalog, FTS and staging growth
(`WritePathImpl.#prepareMinimum`, `#metadataRetry`, `WriteCredits.growTo`, each called with
`statementWaits` from `begin`, a step's admission, `reserveCommandRows`, `prepareCatalog`,
`prepareFtsMutation`, staging and commit), with what the statement keeps (`holdings`). A commit
always names holdings, the writer's own when no statement keeps anything beside it (`COMMIT`, DDL,
`CREATE TABLE AS`): counted as the owner's own work, it waited for good for its own rows. Under load, an UPDATE's commit preparation queued while
a second client's cursor ran; the cursor parked, and the UPDATE waited until that cursor's reader
finished. Then a statement's metadata minimum did the same: two clients' parked wide cursors, and
a third client's 100-row UPDATE waited 43 s; 13 parked cursors, and a 1-row UPDATE or INSERT waited
29-45 s, forever under a liveness lock (Fable P1). `#refuseBesideOutside` refuses the oldest such
job the safety order never serves when it would fit without the outside bytes (parked cursors,
pinned cache bytes): transient, like a member. Only the owner's background work (a flush, a merge,
recovery) leaves `statementWaits` unset, and waits for those events.

**The backstop.** The safety order is only as exact as every holder's figure: a byte kept for good
that a figure leaves out counts as finite, and the wait for it would never end. So the governor also
watches itself while anything waits (`watchQuiet`), whatever asked: a row read, the growth of a
commit, or the buffers of a statement's own query. When nothing moves for three 100 ms ticks, and
nothing that runs could free memory (`#stuckWait`), the youngest waiting statement is refused
(53200); the rest go on, or are judged again.

- **What runs.** Running work holds a grant while it runs, so a grant that nobody waiting keeps means
  "not stuck". The write path's own work (a flush, a merge, a commit's encoding, maintenance, a log
  append) holds none, so the write path registers itself (`QuietOwner`), and one rule covers all of
  it: work runs while one of its storage operations is in flight (`still`,
  `storage/operations.ts`), and it moves whenever an operation starts or settles, or long work
  resumes after a yield (`moved`). Everything else such work can wait for is in this worker: memory,
  a lock, or other such work. Nothing says that it runs because it has begun: a flush whose growth is
  queued frees nothing. Resumed yields count for the whole worker, so a second database that computes
  in the same worker puts a refusal off while it computes.
- **What the writer's turn keeps.** `keeps` names what the statement with the turn holds, `taken`
  says whether anyone has the turn. All a statement keeps must be named there
  (`StatementImpl.keptWhileWaiting`): its query's grants (`QueryRuntime.keep` for one made beside the
  plan) and its native root's (`rootGrants`). One left out looks like running work, and the wait is
  never refused. The governor compares its own grants: a wrapper (`ReservedGrant`, `DeferredGrant`)
  is named by the grants behind it (`accountsOf`). `testing/statement-names-memory.test.ts` checks
  every wait of generated queries.
- **Waits that ask for nothing.** A statement can wait for the writer's own flush, for a merge, or
  for older readers to leave, and those may wait for memory. It registers that wait (`waitForWork`,
  `#besideOwnWork`), which keeps the watch going with every queue empty. It is refused only when no
  request can be: refusing a request may be all it waits for. A statement must never wait for what
  its own query holds: nothing here can see that wait's end (a native write step waited for rows its
  own source read had borrowed). Nor may a subquery that has to wait for memory first wait for reads
  of the statement around it (`sizingSettled`): one of them may be waiting for the subquery's value.
  It settles its own (`runInnerPlan`).
- **What is left waiting.** A request without the turn waits for a parked cursor, a live query, or an
  open transaction that runs no writing statement (`idleTransaction`): those are their callers' to
  end. An app that awaits such a request inside its own transaction waits until the transaction's
  idle timeout (30 s) ends it. While the statement with the turn runs or waits, the request is
  refused like any other, transient (`overCap: false`): what that statement keeps comes back.

The watch acts only when nothing moves, so what the write path repeats must end by itself. An attempt
refused metadata starts over from nothing (`MetadataBudget.retry`), and a refusal names one
allocation, not the attempt's whole need: a flush of 422 one-row memtables beside a waiting read
encoded them all again for every 170 bytes, for minutes. From its second refusal on, an attempt is
therefore also given ahead, from the writer's unused credit or free memory, as much as it grew by so
far. It never waits for that part and is never refused for it
(`write/metadata-steps.test.ts`, `testing/flush-beside-waiting-read.test.ts`).

Three waits of a statement never ask the governor themselves, and could still end up waiting for
the statement's own memory:

- **Its sequence log.** `nextval` logs a reservation in the middle of the statement, beside all it
  holds. It never waits in the governor: the commit account keeps `SEQUENCE_LOG_BYTES` (16 KiB) from
  the end of the open to close, a lifetime holding, and while queued frames use it the reservation
  waits for the log to drain, which needs no memory (`WritePathImpl.#logSequence`).
- **A log recycle.** It keeps back the frames appended while it flushes every table, and a strict
  read waits for its reservation to be durable. When the owner's work waits in the governor, the
  recycle gives those frames back to the old log and gives up (`#yieldRecycle`).
- **A flush.** A write step under backpressure waits for the running flushes, whose growth is the
  owner's and is never refused. The step asks `ownerWorkBlocked(chain, holdings)`: when the safety
  order can never serve that growth beside what the statement keeps, the statement is refused
  (53200) after three quiet 100 ms ticks, and the flush runs once it has unwound (`#besideOwnWork`).
  While a transaction is open the flush waits even when its minimum is above the cap beside what the
  transaction keeps, because the transaction's end frees that; counted as held for good, it failed
  the write path, and with it every later statement. It is decided again when the transaction ends
  (`OwnWait.besideTransaction`, `write/growth-beside-transaction.test.ts`).
- **A COMMIT beside a waiting flush.** A flush refused metadata has unwound, so what it is to get is
  no part of what a COMMIT needs: the COMMIT goes first (`WriteCredits.#parkWaiting`), and the flush
  asks again for what it took. The exception is a flush that does not fit beside the transaction's
  rows at all: a COMMIT keeps those rows until a flush has written them, so that flush might never
  run again and would end the write path. There the COMMIT is refused (53200, transient) and rolled
  back, the flush runs, and the same transaction then fits (`write/commit-beside-flush.test.ts`).

`write/statement-own-memory.test.ts` holds these for each step beside each state of the writer;
`testing/sequence-memory-pglite.test.ts` compares whole statements with PostgreSQL.
`memory/caller-wait.test.ts` and `memory/quiet-watch.test.ts` hold the governor laws;
`testing/cursor-caller-wait-memory.test.ts` the production repros;
`testing/write-form-pressure-*.test.ts` run every write form at small caps, alone and beside other
connections.

Whether a refusal fits once the outside bytes leave is read from the safety order's own state
without them (`#bank`'s `without`): the pinned cache bytes, the parked grants and the parked pins,
each taken out exactly as the state counted it, loans as loans, and each owner's figure read again
at the pins that remain. A parked cursor's progress loan uses only physical room, so it frees no
ordinary room (Neon P2-3: its whole holding was added to an ordinary request's room, and a request
that cannot fit on an idle database was named transient). The parked grants are among the grants
a credit move re-runs the knot check for (`#boundReads`), and the parked pins join their space's
union in the knot cache's inputs (`#knotInputs`), as they do in the order (Neon P3-1).

`#breakKnots` decides `overCap` from the unclamped room: a request that does not fit even after
every staying byte (pinned cache, parked cursors) leaves is deterministic, never transient. The
write path's row read records what it copies into its output (`KnownReadBytes`): the large
out-of-line bytes of whole pages it reads, and the variable-length bytes of the requested rows of
unpublished memtables (a 45-row bulk UPDATE of 5 MiB rows knew only its 44 stored rows). A
transient refusal whose known need exceeds what an ordinary request may ever be granted beside the
lifetime holdings (`usableCapacity(false)`) is reported as deterministic, because no retry can fit
it.

A write path that full browser storage stopped keeps rows, log frames and FTS records until its
owner reopens. It registers them as lifetime holdings, since nothing running here gives them back,
and names them in `LifetimeInGrants.passing`. A request that fits only without them is refused at
once, but as transient (`overCap` false): it fits again once there is room.

## Legacy isolated grants

EXCEPT and hash joins preflight a compound transition before their first loan: key encoding,
representative/table ownership, copied hash keys and page/replay workspace. A borrowed wide
row is encoded straight into its spill page, and a single-row join output borrows its build
chunk. Borrowed spill rows keep only the staging schema’s declared prefix; hidden source
sort keys never become extra checkpoint fields. Page-step preflight takes the maximum
of reserved I/O workspace and overlapping read/encoder/page buffers, rather than
adding the same workspace twice. Dead encodings retire before the next phase. The chunk table/replay step pins its
preflight credit through all intermediate frees; it returns that credit only after the
chunk and temporary outputs close. The pool's second-loan guard stays in force.

Complete execution admission bounds EXCEPT by four variable-row copies (key, copied key,
doubling representative arena); joins add a fifth for the probe/key replay overlap. MARK
joins with encoded correlation groups also keep a separate group-key table and reserve a
sixth copy; their variable group encoders are charged to the shared pool and closed with
the table. The
one-MiB blob floor is applied after multiplying actual source/parameter bounds, so
small-row minima and unrelated operators keep their existing floor. Source/read and aggregate
expression envelopes already contain four copies and are normalized before applying this
recipe; complete checkpoint restore envelopes are never multiplied again. Parameter and
literal bounds count every variable position in the physical row, including repeated bindings.
Literal byte bounds also fund a single literal result value; unopened zero-demand subtrees do
not contribute a bound. This is an honest
compound working-set reservation, not a relaxation of the one-loan rule or an increase to the shared reserve.
Join keys are position lists, not sets: repeated indexes contribute again to the encoded
key bound. Chunk loading and table construction measure projected key positions,
including encoded MARK correlation prefixes. Spill writers record scalar key-page bounds
before replay reads; saved continuations retain these bounds without old grants or vectors.
SQL admission follows each repeated column to its literal, owned parameter slot or selected
source-column prefix. An unrelated payload keeps its ordinary row bound. Per-slot sizes
survive pressure checkpoints; already-complete saved bounds are not multiplied again.
Unknown expanding expressions keep their existing conservative recipe.

A complete query whose simultaneous protected working set exceeds its cap still receives
its existing typed admission refusal.

Existing direct operator fixtures can still admit incomplete minima and use the shared
progress reserve. They must repay a loan without requesting another memory resource.
They are not the executor's concurrent-execution admission protocol. The compatibility
`makeRoom` read path waits/reclaims when the caller holds no allocated input; a caller
retaining input must use an admitted read step. `ReadStepBoundaryError` identifies a
violated internal protocol, rather than treating ordinary pressure as `ReadDeniedError`.
One case is ordinary pressure: a finished read whose lease does not fit the reader's own account.
The error then carries the lease's bytes. Readers with a smaller step ask `readRefused`
(`page/read-ahead.ts`) and take it: an index's rows are read one by one
(`testing/index-read-memory.test.ts`), and a scan holding the pages of several read intervals goes
on with one at a time (`testing/wide-text-scan-pglite.test.ts`). A statement whose smallest read
does not fit ends with SQLSTATE 53200 (`exec/run.ts`); a violated protocol is reported as it is.

`read-step.test.ts` generates two to four executions filling the cap, retained leases,
further reads, downstream allocation, cancellation and FIFO admission. It also generates
room for one part but not the whole minimum and asserts that the waiter holds no partial credit. Its lease-release
mutant must be rejected at downstream allocation, not by a timeout. `reclaim.test.ts`
includes pinned competing holders that release later and abortable full-cap waits.
The stored executor pressure campaign also fills competing breaker grants before
admission and again when scanning starts.

## Publication-stable memory-source steps

Sizing visits every reachable chunk and common byte prefix through `readHint`, using
its own complete FIFO scratch admission. It reads lengths and layout metadata, not
borrowed row payloads. A failed sizing attempt closes before increasing its reservation.
The execution's source minimum includes the provider's resident/scratch bounds,
initial staging, old/new native output overlap, headers, and the private I/O lane.

Ordinary output prefixes fit the byte target. A row larger than the target forms a
one-row prefix and is visited separately. Thus `max(target, largest oversized row)`
bounds output even when a LIMIT, deletion or predicate changes a later prefix's start.
Every hint covers all selected columns; the scan prepares every validity mask, code
array, native int64/interval lane and int128 decimal/scale/special lane before calling
`chunk(..., {hint, context})`. Reusing sufficient buffers allocates nothing. Growth
charges both old and new arrays; closing after a suspended read drains returns them.
A sparse predicate still reads a vectorized bounded prefix before limiting active rows.

Hints remain sufficient after publication; their byte bounds may only shrink for the
same request. Whole logical values are counted, including values spanning multiple
1 MiB format blobs. B3 streams their fragments into the prepared output instead of
assembling an additional whole value. A source minimum plus downstream minima above
the owner cap raises `MemoryAdmissionError` before input execution.

The generated production check covers real memory views, publication after sizing,
observed large payloads, concurrent executions, cancellation between decode and delivery,
exact caller output identity, and zero retained grants. A mutant omitting the bounded
step fails its API-boundary assertion; a mutant omitting output charge fails before the
caller observes uncharged buffers. Provider-level layout, I/O cancellation and publication
invariance tests live in `write/memory-read.test.ts`.

Direct legacy operator fixtures and explicitly opted-in legacy index readers can omit
the bounded option and retain the old borrow API. Ordinary SQL requires a planned cursor
with a dedicated grant admitted atomically with its bounded payload read and downstream
minimums; pending cursor calls drain before that grant closes. The structural page-sizing helper keeps its conservative legacy fallback for
such callers without `readHint`; production access segments always provide hints.
That fallback is not a production proof, and no semantic oracle or R21 waiver is used.

## Aggregation workspaces

A regular aggregation chooses its memory strategy before applying any transition. A complete
fixed-width scalar bound, exact direct-address bounds, or a complete codebook-domain certificate
can authorize the hash path. The hash minimum covers table/translation growth, every old/new
buffer overlap, ordinary-state promotion and output. An allocation is synchronous inside that
admitted workspace; it does not borrow shared headroom. A short synthetic budget at the raw
transition-engine seam is an accounting error, not a resumable `push`.

The optional domain probe owns one complete temporary native admission. It reads the pinned
snapshot's codebooks, or a publication-stable bounded key/payload scan for a memory tail. It
drops every reader and grant before requesting the execution minimum. Only bounded numeric
certificate metadata survives. Thus planning cannot retain one part of the execution minimum
while waiting for its other parts, and competing planning executions cannot form a credit cycle.

Without a complete certificate, eligible ordinary column aggregates start with a bounded
hash workspace. They request optional headroom asynchronously at transition boundaries.
A pinned competitor causes the hash pass to stop admitting new groups: resident groups
continue in place and other rows enter stable hash-partitioned tapes. Each group finishes
in one pass. Recursive partitions preserve that group's source order; no partial floating
states are combined. A bounded resident job directory collapses children onto one tape
when it would otherwise grow, preserving each group's order.

When a resident variable state cannot grow, its exact transition fields and DISTINCT
membership are checkpointed before any unapplied input is spooled. The producer then
spools its remaining child once and closes its readers, leases, buffers and grants. The
execution retains its original snapshot pin. The runtime moves quiescent result credit
into the shared idle pool and atomically admits a restore phase: state, bounded I/O,
remaining operators, owned parameters and result credit. A pressure-only stable merge
sorts state, membership and suffix records by group key, record kind and input ordinal.
It restores one group's fields and membership before its suffix rows, so a combined
resident set above the restore cap cannot force refusal or endless hash repartitioning
under skew. Native scalar copies retain -0/Sxx, exact NUMERIC coefficients/scales and
byte extrema. Compound checkpoint rows are measured without copies, then fully funded
before native materialization. The input scan is not re-executed. The saved progress
bound is carried intact, without applying its compound multiplier a second time.
Cancellation of an in-flight nested spill belongs to its holder: the aggregate wrapper
drains it without rejecting another execution's FIFO admission. Active-owner spill
failures still propagate.

Plentiful-memory executions neither checkpoint nor spool. Fixed COUNT/float states with
bounded fixed-width keys use the admitted I/O budget for emission, so an unchanged
resident group does not need fresh hash headroom merely to produce its result. Waits
remain cancellable and use the shared task clock; cleanup drains all started I/O.

JSON and hybrid-aggregate handoffs use one ancestor registry and the same shared idle account.
They reconstruct unary parents and checkpoint retained EXCEPT counts, first-left ordinals and
representatives, join build/match/deferred-probe state, and pre-evaluation window inputs.
Completed EXCEPT left arms and completed join builds are excluded from restore admission and
never reopened. Checkpointable windows pay the full native initial minimum, including hidden
ordinal sorting; additional saved reader/copy bytes are added once from immutable base entries
and admitted before construction or reads.
Each sealed cut stays in an execution-owned cleanup slot across producer suspension,
restore admission, parameter binding and the resumed recipe. Installing the next owner
precedes clearing the previous slot. Cancellation drains both pending and resumed cuts
before the execution settles; tests check spill bytes before the shared service closes.
Current limits: computed arguments without a proven materialization boundary use the
external fallback; direct-column FILTER transitions
have a conservative full-batch growth bound. Conditional TEXT/BYTES projection outputs
use the pressure-only sub-batching protocol below; uncertified expanding expressions
still need their own complete step protocol. Genuinely ordered DISTINCT and
uncertified ordered-set transitions retain external sorting with independent private progress lanes.
A certified numeric percentile list can instead admit its complete row/group-bounded typed
workspace atomically. Its planning probe releases every temporary grant before that wait;
state, null bits, group IDs, shared selection scratch and output have no synchronous dependency
on shared headroom. If that complete minimum cannot fit, it keeps the bounded external recipe
before input opens. Cancellation drains the owned finish promise before returning state credit.
The raw synchronous hash helpers still require a complete workspace; retrying a partly
applied raw push after refusal is invalid.

The operator tape's directory and the shared scratch service have separate bounds. The
scratch service now admits fixed control/metadata workspaces and retains only scalar
extent-chain coordinates per file. Aggregation pressure tests exercise operator/native-buffer
accounting; the spill suites own the service metadata proof.

## Idle credit at a pressure handoff

`admitGroup` accepts `idleCredit`, a live native account containing no allocated or
loaned bytes. It registers an owner-wide idle pool. All earlier FIFO heads can use
that credit, including ordinary admission, read and loan requests; the requesting
phase gets no private reservation while waiting. `transferCredit` donations wake
the existing drain, and closing the pool unregisters it. Registered pools cannot
allocate or borrow: their credit is idle until the drain installs it in a consumer.

Service adopts pooled credit and splits named grants synchronously, without a
callback or await between them. Only the deficit increases used/peak capacity.
Unused pooled credit still counts against the physical cap; it does not consume
an ordinary head's active allowance. Adopted loan credit follows the existing loan
repayment accounting. Cancellation after service closes every installed named part.
Invalid options and already-cancelled requests register nothing.

The generated `idle-credit.test.ts` campaign covers two to four paused executions,
random complete minima that fit alone, the 8 MiB two-execution case, fresh FIFO
heads, donation wakeup, full-cap pools, cancellation and zero final charges.

The parameter input rule has one exception: after pressure forces an execution
phase handoff, already-admitted owned parameter copies may be checkpointed. Initial
oversized-parameter refusal remains unchanged. Byte payloads are written in bounded
fragments and restored only inside the new admitted input account. Caller buffers
are never reread; their contents may already have changed.

## JSON group comparisons and delivery

JSONB and SQL-array group boundaries reserve both decoded semantic operands as one step.
Representatives using at most 64 KiB of charged storage remain in the fixed workspace;
larger keys use a native
record file between input rows. Restoration prepays its retained row, comparison operands
and bounded I/O before reading. Every borrowed byte retires before the next row.
Semantic source bounds measure one row separately from the ordinary batch read envelope;
parameters and expanding JSON checkpoints retain their complete measured bounds.
Tiny ungrouped JSON aggregates use 512 KiB of shared fixed workspace plus 256 KiB per
transition, with independent sort minima where needed. This is not a whole-query 2x bound.
Result-owned delivery additionally reserves the exact frame descriptor metadata, so a
fully occupied ordinary pool cannot make adopting an already charged payload need a new loan.

JSON aggregate semantic grouping budgets follow the grouping columns separately from
aggregate payloads. JSONB comparison reserves two decoded trees (24 bytes per encoded
key byte per tree); SQL arrays use 32 bytes per key byte per tree. Ordinary encoded
row copies remain separate. Literal and owned parameter fields retain their own bounds;
source keys use selected-column one-row bounds. Expanding JSON checkpoints retain
per-field byte high-water marks for the next atomic admission, without old grants.

## Aggregate physical steps

Logical aliases are packed before aggregation, so a spill row contains each proven
immutable binding once. Its merge bound covers two decoded pages plus the output
row/page; saved group keys separately use the rounded one-row arena. Fixed-transition
restoration over known byte/native scalar layouts shares a native progress account
across helpers: the simultaneous peak
is bounded by feed (decoded/aligned input plus writer) or merge (inputs, output, one
saved key). Helpers retain local limits, but actual allocations charge that account
once. Feed room is trimmed before merge and capture; live key bytes remain charged.
The account closes only after its last helper, including cancellation cleanup.
Progress never backs persistent hash state. Wide pooled records select raw-value
comparison before sorting, so spill pages have no additional normalized-key payload.
Unknown widths, parsed operands, wide coefficients, and variable transitions keep
their independent recipes; the new shared bound does not certify those layouts.

### Conditional projection steps

TEXT/BYTES CASE, COALESCE and NULLIF projections first try the ordinary batch
allocation. Successful batches neither inspect widths nor run a sizing recipe. An
internal allocation denial delivers no rows; the owner retires that attempt's partial
payloads, then bounds intermediate buffers from borrowed slots and reachable branches.
Each materializing selector is counted once, including old/new resize overlap. The check
reserves nothing and runs synchronously with the retry, without a competing allocation.

When credit is insufficient, the owner halves the active prefix down to one row.
Single-row selector chains borrow their surviving value (or emit null), needing no
variable payload bytes. Pressure prefixes grow exactly. Input transfers and reusable
outputs stay owned until downstream readiness; cancellation stops the loop and cleanup
waits for the borrow fence. There is no global memory wait while retaining input pins,
and no extra worst-case admission minimum.

A vectorized expression data error takes the same precise path in ordinary and pressured
execution: replay the failed batch in input-row order, evaluate each row's target list
in order, offer complete successful rows, then raise the first failing expression of
the first failing row. Filters likewise replay their failed batch and offer earlier
survivors before the error. CASE/COALESCE masks stay lazy. Only expression evaluation is
caught: downstream errors and cancellation are not replayed. This is safe only while
volatile kernels remain refused; the generated volatile-refusal guard must be revisited
before allowing them. No already delivered prefix is replayed.

The memory certificate covers borrowed TEXT/BYTES leaves, identity casts and conditional
selectors. Other variable producers retain their operator-specific protocols (JSON has
its own pressure handoff). An expanding producer needs a proof for its smallest step;
otherwise checkpoint evaluated values and release pins before atomic re-admission.

All compiled expression operators, including internal sort/join key helpers and
recursive steps, register with their recipe owner. Cleanup waits for pending expression
borrows even when the plan has no pressure phases. While the compiler arena exists,
its reserved account defers a native breaker's close; after every borrow ends, the arena
releases its buffers and the owner releases that close hold. This adds no credit or loan.
An inactive helper returns no promise, preserving synchronous ordinary completion.

The receiving result sink also uses exact varlen growth for a one-row copied frame.
Rounding that payload to the entire byte window would leave no room for its separately
charged offsets and frame metadata, forcing an unnecessary progress loan under a pinned
competitor. Multi-row frame sizing and complete admission envelopes are unchanged.

After each pressure prefix reaches downstream readiness, its dead assembler payloads
and vector references are retired. A later funded full batch therefore allocates its
payload without overlapping a smaller stale pressure arena. Fixed compiler buffers
remain admitted, borrowed source values are untouched, and ordinary batch reuse is
unchanged. The two-batch peak generator checks this boundary against the fitting normal
path, including partial pressure followed by an ordinary batch.

### Hash key resize steps

Key admission uses the ordinary growth policy and its existing batch request.
The hash allocation guard measures current buffers plus the requested replacement
once, before allocating; it never grows credit synchronously. If speculation would
exceed funded headroom, no aggregate transition has consumed that batch yet.
An empty pass discards the incomplete key table and splits its input prefix. A pass
with committed groups checkpoints only their canonical keys and exact state, spools
the untouched batch/suffix, then retires the old producer graph before atomic phase
admission. Restoration applies the saved state before those rows, without reassociation.
The partially changed lookup is never reused. Existing batch-boundary reclaim waits
remain cancellable; a pinned holder selects split/spill. Ordinary funded batches do
not scan widths again, change buffer capacities, or reserve additional memory.

Growing sequence aggregates (`string_agg`, `array_agg`) reuse the native fragment and
phase-handoff protocol. Fixed serializer/bitmap buffers and one scalar codec scratch
are charged before allocation; full values stay file-backed until the producer graph
retires. The delivery admission includes the measured serialized row, bounded read I/O,
owned parameters and retained native-parent minima. The actual complete delivery minimum uses the serialized output, including array headers
and NULL bitmaps. Sequence results adopt tight buffers directly; unlike JSON conversion,
they do not impose an automatic two-times-value refusal.
A direct projection that repeats a result field adds only its independently mutable
client copies to that row's peak; maxima from different groups are never summed.
Text/array concatenation uses the same expanding-expression handoff. No kernel waits
for global credit with a pinned input, and caller parameter buffers are never reread.
Its native serializers run inside the existing byte-expression runner: the count pass
reserves exact output, the copy pass slices payload and NULL-bitmap work on the shared
task clock, and cancellation unwinds the prepaid scalar scratch and output charge.

Row-local value-size failures (SQLSTATE 54000) use the same saved-prefix ownership
as row data errors (22xxx). The producer is retired, the complete prefix is admitted
and delivered, then the error is raised. This does not defer memory admission
(53200), cancellation, unsupported plans or storage faults. Aggregate array bounds
are checked at finalization so a later transition error retains PostgreSQL's precedence.

Output-function casts to TEXT share the existing resumable byte-expression workspace.
Fixed scalar output has an intrinsic 48-byte per-row bound. NUMERIC streams scale
padding; arrays stream dimensions, separators and quoted borrowed elements. Before
decoding a NUMERIC array element, its normalized coefficient width funds the ASCII
hex buffer, BigInt and decimal spelling (4096 + 16 times coefficient bytes), not an
array of per-byte strings. Scratch returns before advancing to the next element.
The legacy array visitors keep their caller-funded decode contract and validations.
Completed native TEXT rows use their coupled measured delivery size plus independent
alias copies; no JSON conversion multiplier is applied to those completed rows.
Downstream operators keep their complete progress envelope. Pressure handoff, shared
task-clock slices and cancellation retain the existing ownership protocol.

## Native result retention

A private result frame may offer `adopt(take)` before release. A cache receiver uses its
registered `takeFrom` handle, moving existing ordinary allocated/held credit without a
free-and-reacquire gap. The frame still returns stream credit normally; its old cleanup must
not refund the adopted payload. Refusal leaves both owners unchanged, and a frame adopts once.
Result metadata includes both adoption closures in the complete delivery envelope.

Deferred native result accounts forward this operation to their installed reservation. A
reservation can transfer a wholly fixed ordinary allocation; progress-backed or mixed growth
allocations are refused. The receiving live runtime keeps retained state bounded, accounts
clone credit until acknowledgement, and treats refusal as a retained-result memory error.
The owner may evict acknowledged baselines while another execution runs. Frame retention does
not bypass whole-execution admission, cancellation, or IO fences.
