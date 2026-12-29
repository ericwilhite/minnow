# Live-query runtime

This directory implements reactive SQL subscriptions on the owner (`runtime.ts`, `key-stream.ts`,
`state.ts`, `rows.ts`) and their receiving state cells consumed by `owner/live-store.ts`.

## Execution and delivery

- **`LiveRuntime`** belongs to one owner and attaches lazily to the write path's `ChangeFeed`.
  Table-dependency proofs limit re-execution to affected tables; catalog changes, snapshot
  replacement, and missed notifications fall back to full invalidation.
- **Runs:** Up to eight queries run at once, fewer after a refusal for memory. Each pins its own
  committed snapshot when it starts, and a commit during a run marks the query again: it runs once
  more after it, never twice at once. Those longest out of date go first, cheap ones before dear
  ones of the same age, and the last place is only for a cheap one.
- **Turns:** The changed results of a round are sent in one turn, once all are there or
  `LIVE_TOGETHER_MS` after the first; later ones share turns by the same rule. `Live.more` tells the client
  that another result of the turn follows, and it hands them out together.
- **Protocol & backpressure:** `ProtocolClient.subscribeLive()` returns synchronous `refresh()`
  and `close()` handles. Subscriptions queue in the client request window (re-subscriptions on
  reconnect bypass the 4,096 / 256 caps so already-open live queries are never dropped).
  `onResult` and `onError` promises backpressure delivery; a 60 s unacknowledged delivery ends the
  owner handle and triggers client re-subscription.
- **Tabs that do not answer:** Two seconds after it was sent (`LIVE_HELD_MS`), the live share no
  longer pays for an unacknowledged result. The subscription stays, and its next run still waits for
  the acknowledgement, so a tab gets results in order and none is skipped without the owner knowing.
  A tab that was not heard of since then gets one result each `LIVE_PROBE_MS`, to see whether it
  answers.
- **Waiting for room:** Smaller queries go before one whose result has no room in the live share.
  After 5 s it says that other live queries hold the memory, like one that was refused. One that
  shows rows waits up to 30 s for its turn, as long as the results before it go out one by one.
- **Request slot:** Initial `done` settles the ordinary request slot. Later `live` updates use their
  own handle and acknowledgement token.
- **Acknowledgement:** `onResult` resolves once the rows are installed, all or nothing, and rejects
  before that. A rejection gives the credit back, keeps the last good rows and does not advance the
  accepted version, so the same rows are tried again. A refresh or a new connection replaces the
  running decoder job, which must check that it is still current before it publishes.
- **Retirement:** Owner close and snapshot import drain every run's `cleaned` (`Execution.settled()`)
  fence before closing or admitting replacement so cancelled scans and diagnostic scratch never leak.

## Results that did not change

- Results are compared by value, since a commit can move a value to another place in the frames.
- The owner keeps no result, only a 128-bit fingerprint of its encoded frames
  (`live/fingerprint.ts`), and sends no result with the fingerprint of the one before it, whatever
  rows were written or deleted meanwhile. That holds for rows that got other keys
  too: the stream below tells of them, and the next result says that it shows them (`keysThrough`).
- The page (`sameLiveResult`, `live/equal.ts`, tested by `testing/live-equal.test.ts`) does not decode
  a result equal to the last it installed: a ready store keeps its snapshot, version included, and
  notifies nobody; after loading or an error it publishes the same rows again.
- `LiveStore.refresh()` of a ready store shows no `"loading"`. A failover does.

## Key changes

- **Stream:** a connection that asks for them (`keyChangesOpen`) gets every key change of every table
  once and in order, read from the stored forwards (`key-stream.ts`). So a rekey of any size is
  complete, and a page that reconnects goes on after the last ordinal it delivered. When some have
  expired, the owner says where the stream goes on.
- **Order:** a live result names the last key change it shows (`keysThrough`), and is sent after it.
- **Backpressure:** past 1 MiB of unacknowledged parts the stream waits, and the results of its
  connection wait with it.
- **Queries that name a key** depend on the forwards too: they run again when a commit writes some.
- **Without forwards** (`keyForwardRetentionMs: 0`) nothing is streamed. The change feed then keeps
  the keys that commits changed (64 commits and 1 MiB at most, open transactions included), so that a
  result can say which of its rows have a new key. Past that, and after a catalog change, an owner
  failover or a snapshot replacement, results start over (`reset`).

## Memory bounds and snapshot replacement

- **Owner side:** All live metadata, parameter captures, results until they are acknowledged, and
  diagnostic scratch (capped at 64 KiB, 32 graph nodes, 64 fields, depth 8) are charged to the
  governor, using at most one quarter of ordinary owner capacity. A run takes the room for its
  expected result before it starts, so that no query runs for a result that cannot be kept. While a
  request waits in the governor's queue it may take back what a run has not used of that room, since
  the run itself may wait behind it. A frame's memory goes back to the execution at once and the live
  share pays for the bytes it keeps. A run that was refused memory halfway counts the rest of its
  result, so that the next one asks for what it takes: in full frames (`result-size.ts`), and never
  for more than open queries leave free. It stops as soon as the count is more than the live share. With little memory a run makes small frames, which take
  much more than their rows; they are joined as they come (`join-frames.ts`), so that what fits does
  not depend on how the run cut them. The short-lived copy that sending makes may go over the
  share. A result that was finished can always be sent. After a transient
  `MemoryAdmissionError` (`overCap: false`) the query runs again by itself, soon at first. After its last
  try it rests: until what it missed comes back (`MemoryGovernor.watchFreed`), or its data change.
  Because the shortage is an estimate, one of those that rest also tries every look at the clock,
  each after 2 s at the earliest, and if it gets its memory the others follow. A subscriber keeps its
  rows and hears of it once after 5 s. "Never" (`overCap: true`) is said only for a result that is
  too large in the largest frames there are, or that did not fit with nothing else running. Such a
  query rests ten times as long as its run took, from 2 s to 60 s, also when its tables change, so it
  takes a tenth of the time at most; `refresh()` ends the rest. The next run of a result that was too
  large only counts it, beside other queries and without taking room from them, and if it fits by now
  the one after that has it.
- **Client side:** Receiving stores (`owner/live-store.ts`) share a budget of `memoryLimitBytes` per
  client (`ProtocolClient.liveMemoryBytes`, by default the owner's default for the device), further
  bounded by `memoryBytes`. `owner/live-source.ts` compares a delivery with the last one in its
  encoded form and decodes only the rows that changed. Memory is charged before it is used and
  counted by `owner/live-bytes.ts`, an upper bound of the heap that `testing/live-memory.test.ts`
  measures. A first result leaves room for the largest result shown to arrive once more, and a
  quarter of that for small ones; one that is eight times smaller only needs room for itself twice.
  An update that would stay in that room, for instance because an old row keeps the text of the whole
  last result, is made anew instead, as a reset. An update refused for what other live queries keep
  stays unacknowledged, tells so after 5 s, and waits in `owner/live-account.ts` for room. A first result waits behind the updates, and only while another
  delivery is at work: then its subscription ends, so that it takes no memory of the owner from the
  queries that are shown, and starts again once there is room. Rows of a custom
  `decode` are walked instead: `SharedArrayBuffer` views and accessor/host objects are refused, and
  an `ArrayBuffer` counts with its whole capacity.
- **Snapshot replacement:** `databaseReplaced` runs `onReset("databaseReplaced")` synchronously,
  aborts active decoders, clears rows and rekey baselines immediately, and rejects further calls
  with `DatabaseReplacedError` (`MINNOW_DATABASE_REPLACED`).

## Running live tests

```sh
pnpm exec vitest run --project unit --no-file-parallelism \
  packages/core/src/next/live \
  packages/core/src/next/testing/live-*.test.ts \
  packages/core/src/next/write/changes*.test.ts \
  packages/core/src/next/exec/retirement.test.ts
```
