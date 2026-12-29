# Memory governor and admission rules

One `Governor` (`governor.ts`) enforces `memoryLimitBytes` across the whole owner: memtables, page
and metadata caches, running queries, spill buffers, and live queries' stores. It counts managed
memory; what the browser uses beside it is not counted.

The law behind every rule here: a statement finishes, or is refused with SQLSTATE `53200`. It never
waits for something that cannot come.

## GOVERNOR-WAIT-POLICY

Code comments cite these points by number.

- **Point 3.** A request for memory has three outcomes: a grant, a wait that can be cancelled, or a
  spill. Never an untyped internal error.
- **Rule 4, lifetime holdings.** Memory that stays until close (the write path's fixed accounts, the
  scratch control, the space's permanent storage) is registered as held for good, at its exact
  figure. Every bound subtracts it.
- **Point 5, the wait bound.** A waiting request is judged against what can come back: the cap less
  the lifetime holdings and less what its own statement keeps while it waits. A request above that
  bound is refused at once. One at or below it waits, and is served once the others release. What
  an independent holder has now never decides a refusal.
- **Point 6, one holder chain.** Growth asked for while its asker holds memory (`holdsCredit`) goes
  before other requests. This is free of deadlock only because holder chains never wait for each
  other: growth names an open chain, a governor has one writer chain, and no other chain grows while
  a writing transaction is open. The governor checks this (`HolderChainInvariantError`).

## Native credit groups

- `admitGroup` takes the complete minimum of an operator or a step in one admission and splits it
  into named grants. No part is held while the group waits, and cancelling returns all of it. The
  entire minimum is one FIFO admission.
- By default a group draws from ordinary capacity (the cap less the progress reserve, one eighth of
  the cap and at least 1 MiB). A group whose minimum already holds all it needs to progress sets
  `includesProgress: true` and may use the whole cap. It must then never ask for a shared loan.
- `transferCredit` moves unused ordinary credit between two live grants of one governor. The queue
  never sees it. Loaned bytes and live allocations cannot move.
- A cache's `takeFrom` moves a buffer's charge out of a grant, so there is one count and no second
  counter that can go stale.

## Optional work

Work that a statement can do without (a probe for a faster plan, a late sort) asks for little:
never more than the progress reserve, and less than the statement's own next step. Past that it
grows only when memory is free at once. When it is refused, the statement takes its other plan and
returns the same rows. A larger request would wait at the head of the queue and hold up every other
statement for something its own statement does not need.

## Write-owner minimum

- The write path admits its row, I/O, metadata, commit and merge accounts together.
- Memtable rows leave memory only through a publication, so they count as required input. Two write
  engines on one governor could each keep rows that the other's step needs. `write/owner-claim.ts`
  therefore allows one write engine for each governor (`WriteOwnerConflictError`).
- A background merge whose minimum cannot fit is left unmerged and does not fail the write path.
  `maintenance.mergeFailures` counts the refusals and `maintenance.lastMergeFailure` keeps the last
  message.

## Execution admission

- **The minimum of a plan.** An operator reserves room for a step over the widest row that can reach
  it, not over the widest of the plan (`exec/operator-inputs.ts`). A scan of a small table reserves
  what the rows it holds need, not a whole batch (`sourceTarget` in `exec/plan.ts`). So what a plan
  asks for grows with what each of its operators reads, and one wide table does not make every join
  above the others pay for it. Groups, distinct rows and windows that a statement repeats are one
  part of its plan with several readers (`lower/shared-rows.ts`), so they reserve once.
- **Every larger cap.** A statement that runs alone at one cap runs at every larger one
  (`testing/cap-walk.test.ts`). The least step of a scan is one row, with room for that row's bytes
  alone. When memory is refused to it, the scan first gives back the buffers of its earlier batches.
  A plan that leaves less than its widest row free, the reserve aside, takes its smaller forms as one
  over the cap does: its expressions grow into what it leaves. Two steps of one operator that run at
  once, a window's row to storage and the merge step under it that made the row, borrow from the one
  progress room that the plan reserved.
- **In turn.** A join reads its build side to the end before its probe side, and a set operation one
  input after the other. The operators under such inputs take their shares of one grant, one input
  after the other, so the plan reserves for the largest input and not for the sum
  (`exec/turns.ts`).
- **Smaller before refused.** Where the usual buffers would take a large part of the room, the joins
  of a plan start with small ones, which grow with the rows that come (`HashJoinSpec.compact`). So a
  wide query of a few rows leaves the pages in the cache (`testing/wide-plan-caps.test.ts`). A join
  over values that the plan makes keeps its usual ones while they fit, because a small one cannot take
  a value wider than its step. A condition over a made value does not put it in the rows.
  Where a plan is still over its room, its scans take smaller batches, with room beside each for the
  pages that its filter decodes. The room is what is free beside other statements, not only the cap.
  Only the smallest form of a plan is refused: `testing/plan-minimum-pglite.test.ts` holds it to a
  fixed part and a part for each operator. Where memory that the database holds for good grew while a
  plan was sized, its joins take their least form before it is refused. A plan with an
  optional late sort does so before the ordinary plan replaces it, and that one is sized anew.
- **Smaller batches cost no more reads, and no more pieces of the result.** A query of one table
  gives about as many pieces under a small cap (`testing/filtered-scan-memory-pglite.test.ts`). How
  far a scan reads ahead follows the memory that is free, not its batches. Read-ahead has a grant
  that never waits and goes back when anything asks (`page/columns-ahead.ts` `admitSpare`), and it
  takes nothing from the credit of the reads a step needs (`ReadOptions.ahead`).
  `testing/cold-read-transactions.test.ts` counts the transactions.
- **Inner plans.** A subquery that is refused beside the plan that waits for its value is refused by
  its own statement. The outer plan gives its memory back and starts over with the subquery computed
  first, unless it has given a row or taken a number of a sequence (`InnerPlanRefused`).
- **Read steps.** A step's complete minimum is admitted before it allocates, and opening the readers
  it needs is part of the step. A table scan gives back the buffers of its stored rows before it reads
  the rows in memory, so its step is the longer of the two and never both. An admitted execution
  never asks for memory that another execution keeps: it spills, or goes on within its minimum.
  Where an aggregate hands its spilled groups to a later phase, the operators of the first close and
  the later one is an admission of its own. Each operator in it keeps the step it had. One over the
  aggregate takes a longer step where the groups hold wider rows than the sizing expected, but none
  longer than the plan's widest row needs.
- **What a statement keeps while it waits.** Its own grants, the memory its snapshots keep from
  release, and, while it has the writer's turn, what the writer keeps until the statement ends.
- **One count for each byte.** A grant counts once by identity, whatever role names it. Snapshots
  report pins by identity (`WaitingHoldings.pins`), and the pins of one space count as a union, so a
  hold that two statements share is counted once. A figure (`pinned`) counts as separate from every
  other one, so engine statements never report a figure.
- **The contract** for an owner whose grant a waiting statement keeps, beside other grants with bytes
  in them: it says where its figure lies (`LentHoldings.retainedIn`). A figure alone says how much
  stays, not which grant holds it. Test builds throw `OwnerPlacementRequiredError`; production
  counts such a figure beside the kept grants, never above what can come back.
- **The memo rule.** A memo only saves reading an unchanged figure. It never keeps what it was read
  from beyond the waiters that use it. A figure that can change without moving its space's version
  is read live every time.
- **A required step.** A running statement may take free room for what it fails without (one row's
  expression, one value's bytes) though others are queued (`Grant.reclaimRoom` with `required`).
  With no ordinary room left, that one step is lent from the reserve if it can be at once.
  The loan is at most 64 KiB, since a cursor may wait for its reader while it holds it. After a row
  that had to borrow, a projection borrows once for as many rows as fit in that.
  A write that still lacks the room waits for it in the session tier, beside all it keeps, as its row
  reads do (`QueryRuntime.waitForRequiredStep`). So do a query that runs for a write and what a write
  keeps for its row triggers (`rowTriggerHooks`). So does a subquery of a write (`initPlanRequest`).
  A read outside a write does not: it starts over. The write first gives back what it has free, then
  waits for the whole amount. What a step has then taken or waited for is not asked back as idle memory before
  the task that allocates it ends (`Grant.keepForStep`): a request in the queue asks at every
  release, also at one inside the step.
  The query of a native trigger body cannot wait beside its prepaid source. It gives everything back,
  waits for what it needed and runs again (`owner/body-host.ts`), unless it calls a volatile function
  or has recorded a row to change: then it is refused.
- **What is kept for the next write.** The writer keeps room for the next write's rows and for its
  commit. While no transaction is open and no write runs, both are idle, though a flush, a merge, a
  compaction or a log recycle runs: those use the metadata and merge credit. So a required step, and
  the growth of a query that `takesIdle`, take them at that moment, without a wait
  (`WriteCredits.reclaimWriteForecasts`), and the next write asks for them again. Admissions and a
  cursor's other growth leave the commit's window alone: a cursor keeps that memory while its caller
  writes, and the write would be refused for it. The credit of a running merge is never taken: it was admitted whole, and
  the merge does not ask for more on the way.
- **A callback that throws.** A `holdings`, `returns`, `owner` or `onLeave` callback that throws
  refuses only its own request, typed (`GovernorCallbackError`, SQLSTATE `XX000`). In `servableNow`
  (which has no side effects) a holder whose callback throws counts as one that named nothing.
- **The refusal's label.** `overCap: false` means it fits once others finish, so a retry makes sense.
  `overCap: true` means it can never fit at this cap. The decision counts what would still be held
  after every open cursor and cached page has gone.

Test builds check these rules: `MINNOW_VERIFY_CACHED_BYTES` reads every memoized figure again,
`MINNOW_VERIFY_KNOT_CACHE` runs the whole safety order beside every shortcut, and
`MINNOW_REQUIRE_HOLDER_REPORTS` refuses holder growth that reports nothing.

**The row step's hold.** From the moment a write step is admitted until it has stored its rows, the
row credit it was given is a floor that reclaim cannot take. Otherwise a request served in the same
pass could take it back, and the step would fail part way though it completes alone.

## Admission order (R*)

Below loans and reads, requests are served in three tiers:

1. **Maintenance** (holder growth, `holdsCredit`): the owner's own progress, such as a flush's or a
   merge's. Any request here that fits is served, though an earlier one waits.
2. **Session**: requests of statements that keep memory while they wait. Any that fits is served. A
   request moves here when its statement comes to keep memory. So no statement waits behind a
   request that waits for the memory it keeps.
3. **Admissions**: requests of statements that keep nothing. First in, first out.

**Running work.** What the writer holds is finite while its own work runs: the work ends, returns
it, and wakes the queue. A request beside it waits. Once the work ends, the request is decided
exactly: served, or refused.

### Knots

A knot is a set of waiting requests in which each needs memory that another one keeps. No release
can untie it. Whenever a pass over the queue serves nothing, the governor runs a safety order over
all waiting requests: it assumes every finite holder has released, and asks who can be served, then
who can be served after that. Those it never reaches are blocked by a knot.

- The youngest member of a minimal knot is refused with `53200`, and the order runs again. A knot
  is refused, never left waiting.
- Only a member of the knot is refused, never a bystander that waits behind it. Growth that a
  statement awaits, and that would not fit with every waiting statement gone either, is refused
  before those behind it.
- Each object counts once, as above.
- The result "no knot" is kept only while every input the order reads is the same. Anything new that
  the order reads must become part of that comparison (`Governor.#knotInputs`).

### Bounded fairness

No tier waits for good while others are served. These bounds apply to a request that fits beside
everything the waiting session requests keep. One that needs their memory waits for them to end.

- A new admission that fits goes first once the session tier has been served past it
  `SESSION_BYPASS_LIMIT` (2) times. Only the head of the queue goes, not the whole queue.
- The oldest session request goes first once younger ones have been served past it that many times.
- Once `WRITER_TURN_LIMIT` (2) writer turns have completed while the same request waited longest, new
  writers that keep nothing wait at the turnstile (`Governor.turnstile`), so the writer goes idle and
  can return memory. The turnstile opens when that request is served, or when the writer goes idle
  and the request still cannot be served. A writer that keeps memory while it waits skips it.
- A request that goes first holds back those behind it only while something runs that could serve it.
  When nothing does, the backstop refuses it, since it lacks room, and those behind it get theirs.
- A read refused only because the owner's work goes first (`BehindOwnWorkError`), or because other
  reads run beside it (`BesideOthersError`), starts over when its caller has seen nothing of it
  (`owner/starting-over.ts`). It gives everything back, its snapshot and the room for its result
  too, and waits until those reads have ended. Reads that start over run one at a time. A read that only open cursors or live queries
  keep from its memory does not start over: nothing says that they will end.
- Every place that frees the writer's slot reports the end of the turn, a cancelled `begin` and
  maintenance too. One that did not would leave new writers at the turnstile.

## Liveness argument

Admission waits FIFO while holding nothing. Once admitted, every active operator already has room
for its next step, so no execution waits for another one's minimum or pinned pages. Growth spills or
goes on within the minimum. What remains depends on things outside the governor: a storage operation
that settles, and a caller that reads its results.

## Waiting for the caller

A cursor's memory comes back only when its caller reads on, and a caller may never do so.

- While a cursor waits for its reader, its memory counts as staying (`waitForCaller`). A request that
  cannot fit beside it is refused at once (`overCap: false`). The cursor is not touched.
- A cursor is therefore sized to hold little. It keeps the recent rows of its snapshot in memory
  instead of room to read them back: keeping its recent rows costs a cursor no reads.
- Writer growth that a statement awaits (its rows, its metadata, its commit) passes `statementWaits`
  and names what the statement keeps, so it is refused beside a cursor like any other request. Only
  background work leaves it out.
- `nextval` logs its reservation in the middle of a statement and never waits in the governor: the
  commit account keeps `SEQUENCE_LOG_BYTES` (16 KiB) for it until close.
- A log recycle whose work waits for memory gives the frames it kept back to the old log and stops,
  since a statement may wait for those frames to be durable.

### A flush

- A write step that waits for a flush asks `ownerWorkBlocked`. When the flush can never get its
  memory beside what the statement keeps, the statement is refused and the flush runs.
- The writer's own work never fails beside an open transaction, whose end frees what it keeps. It is
  judged again when the transaction ends.
- A COMMIT goes before a waiting flush. If the flush cannot fit beside the transaction's rows at all,
  the COMMIT is refused and rolled back, because those rows leave memory only through that flush.

## The backstop

The safety order is only as exact as each holder's figure. So the governor also watches itself while
anything waits (`watchQuiet`). When nothing has moved for three ticks of 100 ms, and nothing that
runs could free memory, the youngest waiting statement is refused.

- **What runs.** A grant that no waiter keeps counts as running work. Idle credit that queries in
  phases share does not: the head of the queue has it already. The write path's own work holds no such
  grant, so it registers itself (`QuietOwner`): it runs while one of its storage operations
  is in flight, and it moves when one starts or settles.
- **What must be named.** All that the statement with the writer's turn keeps is named in
  `StatementImpl.keptWhileWaiting`. A grant left out looks like running work, and the wait is never
  refused. A wrapper is named by the grants behind it (`accountsOf`).
- **Waits that ask for nothing.** A statement that waits for a flush, a merge or older readers
  registers the wait (`waitForWork`). It must never wait for something its own query holds.
- **What only a caller frees.** An open cursor that waits for its reader and a live query are not
  running work: a request that waits for their memory is refused, `overCap: false` when it fits once
  they are read or closed.
- **What is left waiting.** A request without the turn waits for another connection's open
  transaction while that transaction's caller has the next move. Its idle timeout ends the wait.
- **Who is refused.** The youngest that lacks room. One that has room only waits for its place in
  line, and is served once the one it waits behind has gone.
- **Newcomers do not go first.** Once the watch has refused one of those in line, a request that came
  later is refused only when none of them waits any more. Else a client that asks again after every
  refusal would be refused for ever, and the write it is stuck beside would never end.
- **Repeats must end.** An attempt that is refused metadata starts again from nothing. From its second
  refusal on, `MetadataBudget.retry` also gives it as much ahead as it has grown by so far, when
  that is free. Without this, a flush could start over for every few hundred bytes.

## Cancellation ends a reopen wait

An import's reopen passes the caller's signal with `waitOnly`. Cancellation ends a wait, never an
admission that fits: one that fits when it is made is served even with the signal already aborted,
one served before the abort is kept, and one still queued is withdrawn with the caller's reason.
What the caller is told is in the `next/` README, "Import replaces the target".

## Fixed object sizes

These sizes are what the write path charges (`write/step-charge.ts`, `write/ordered-entries.ts`).
`write/step-charge-docs.test.ts` keeps this text and the code the same.

- **Deletion marks.** The marks of stored rows are a table of 16-byte slots that is at most three
  quarters full and doubles as it grows. A table's first mark costs 512 bytes: the table's 128, its
  slot array's 256 and eight slots. After that, a mark costs from about 21 to 43 bytes. In short: 512
  bytes for a table's first mark and about 21 to 43 bytes for each further one. A table whose marks
  were partly pruned keeps its capacity until compaction retires the runs it marks.
- **Index leaves.** An index's first leaf is alone (520 bytes), and each next shared array holds twice
  as many leaves, up to 16 (4,436 bytes, 278 a leaf), so a small table's index asks for 520 bytes, not
  4,436.

## Holder inventory

Every holder site of the engine (holder growth: `holdsCredit`) and how it reports what it keeps
while it waits. The kinds are `memory/holder-reports.test-support.ts`. Every suite runs with
`MINNOW_REQUIRE_HOLDER_REPORTS=1` (`vitest.config.ts`), so holder growth that reports nothing and
does not pass `nameless: true` throws `HolderChainInvariantError` before queueing.
`testing/holder-inventory.test.ts` scans every `holdsCredit:` site in `next/` against the rows
below and verifies each site through real engine wiring.

| Holder (label)                                                                                                                       | Site                         | Chain          | Keeps while it waits                                                                                                                                                                    | Reports (kind)                                                                                                                              | When served                                                                          | The bound counts                                                                                                                                                                                                                                                     |
| ------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------- | -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `write index range` (a statement-bound view's cursor: its `view`, `readOwn()`, `current()`)                                          | write/range-cursor.ts        | writer         | its statement's holdings: the query's grants, every live view's pin, the writer's holdings                                                                                              | `holdings` from `SnapshotImpl.holdings` (`StatementImpl.waitingHoldings`): held grants and a lent owner                                     | keeps its scratch until the cursor closes                                            | the statement's grants and pin until served, the writer by its one figure; the cursor itself is refused above its bound. A read snapshot's cursor never queues; every statement-bound view carries its statement's holdings (one without them is an invariant error) |
| `migration/identity`                                                                                                                 | owner/catalog-migration.ts   | writer         | its statement's holdings: the writer's, every live view's pin                                                                                                                           | `holdings` (`Statement.waitingHoldings`): held grants and a lent owner                                                                      | keeps its scan grant until the scan ends                                             | as the cursor                                                                                                                                                                                                                                                        |
| `alter/added-default`                                                                                                                | owner/added-default.ts       | writer         | its statement's holdings: the writer's, every live view's pin                                                                                                                           | `holdings` (`Statement.waitingHoldings`): held grants and a lent owner                                                                      | keeps its scratch until the default is evaluated                                     | as the cursor                                                                                                                                                                                                                                                        |
| `native root step`                                                                                                                   | owner/native-root-credits.ts | writer         | the root's retained base (its metadata, source, rules and parameters grants) and its statement's holdings                                                                               | `holdings` (the boundary's `holdings` plus the root's grants): held grants and a lent owner; inside a preparation it is forwarded unchanged | its growth moves into the root's grants                                              | the root's grants, the statement's, the writer by its figure                                                                                                                                                                                                         |
| `complete grow …` (the writer's own work: a flush's, a merge's)                                                                      | write/credits.ts `#growTo`   | writer         | the writer's accounts                                                                                                                                                                   | `owner` (`writerHoldings`) and `returns` (each account above its floor): owner work                                                         | returns what `returns` names                                                         | the owner once by its figure, what each served job returns                                                                                                                                                                                                           |
| `complete grow …` (a statement's step; in native command mode its step grows as owner work, `returns` naming the statement's grants) | write/credits.ts `#growTo`   | writer         | the statement's holdings (the executing query's, with the writer's lent)                                                                                                                | `holdings`: held grants and a lent owner                                                                                                    | keeps what it grows                                                                  | as the cursor                                                                                                                                                                                                                                                        |
| `write owner minimum` (open with owner holdings)                                                                                     | write/credits.ts `open`      | writer at open | the owner's permanent holdings (scratch control); inside an import's reopen, the import's funding too                                                                                   | `holdings` naming the import's funding inside its reopen (held grants), else nothing: permanent only; its precheck counts that funding      | keeps its minimum for the path's life                                                | permanent holdings, as every bound does, and the funding named                                                                                                                                                                                                       |
| `portable snapshot load` (with retained input)                                                                                       | write/snapshot-load.ts       | owner          | its retained input, outside any grant it names, less the owner's spill credit (a registered permanent holding)                                                                          | `holdings` with `retainedInput` = the retained bytes (in no owner): kept bytes                                                              | keeps its step until the load ends                                                   | the retained bytes until served                                                                                                                                                                                                                                      |
| `shared scratch control`                                                                                                             | owner/native-boot.ts         | owner          | the open write path's holdings                                                                                                                                                          | `holdings` with the writer lent: held grants and a lent owner                                                                               | permanent once served                                                                | the writer by its figure                                                                                                                                                                                                                                             |
| `owner startup`                                                                                                                      | owner/native-boot.ts         | owner          | the owner's scratch control (a permanent holding) and the import's funding (transport, spool credit) during reopen                                                                      | `holdings` naming the import's funding inside its reopen (held grants), else nothing: permanent only                                        | released after open                                                                  | permanent holdings and the funding named                                                                                                                                                                                                                             |
| `snapshot publication check`                                                                                                         | owner/native-boot.ts         | owner          | the import's funding (transport, spool credit) and the owner's startup grant; at the publish attempt the load's grant too; the space's retained bytes and fixed cache outside any grant | `holdings` naming those (held grants, with `retainedInput`)                                                                                 | released after the baseline read; again on the acknowledgement, or before the reopen | what it names                                                                                                                                                                                                                                                        |
| `in-memory snapshot scratch`                                                                                                         | owner/native-boot.ts         | owner          | what the publication check keeps, and the spool pages charged so far (an import into an in-memory store)                                                                                | `holdings` naming those (held grants, with `retainedInput`)                                                                                 | released when the spooled archive is dropped, before the reopen                      | what it names                                                                                                                                                                                                                                                        |

`exec/preparation.ts` forwards its caller's holder growth unchanged and adds its statement's
holdings (`besides`) only when the request does not already name its own `holdings`.
