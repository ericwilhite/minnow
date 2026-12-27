# Live-query runtime

This directory implements reactive SQL subscriptions on the owner (`runtime.ts`, `key-stream.ts`,
`state.ts`, `rows.ts`) and their receiving state cells consumed by `owner/live-store.ts`.

## Execution and delivery

- **`LiveRuntime`** belongs to one owner and attaches lazily to the write path's `ChangeFeed`.
  Table-dependency proofs limit re-execution to affected tables; catalog changes, snapshot
  replacement, and missed notifications fall back to full invalidation.
- **Cohorts:** Affected subscriptions pin one committed snapshot synchronously, execute up to
  eight queries concurrently, and deliver updates in one deferred task after commit bookkeeping
  and writer release.
- **Protocol & backpressure:** `ProtocolClient.subscribeLive()` returns synchronous `refresh()`
  and `close()` handles. Subscriptions queue in the client request window (re-subscriptions on
  reconnect bypass the 4,096 / 256 caps so already-open live queries are never dropped).
  `onResult` and `onError` promises backpressure delivery; a 60 s unacknowledged delivery ends the
  owner handle and triggers client re-subscription.
- **Request slot:** Initial `done` settles the ordinary request slot. Later `live` updates use their
  own handle and acknowledgement token.
- **Acknowledgement:** `onResult` resolves once the rows are installed, all or nothing, and rejects
  before that. A rejection gives the credit back, keeps the last good rows and does not advance the
  accepted version, so the same rows are tried again. A refresh or a new connection replaces the
  running decoder job, which must check that it is still current before it publishes.
- **Retirement:** Owner close and snapshot import drain every run's `cleaned` (`Execution.settled()`)
  fence before closing or admitting replacement so cancelled scans and diagnostic scratch never leak.

## Results that did not change

- `sameLiveResult` (`live/equal.ts`, tested by `testing/live-equal.test.ts`) compares two results by value, since a commit can move a value
  to another place in the frames. The owner does not send a result equal to the retained one. The
  page does not decode one equal to the last it installed: a ready store keeps its snapshot, version
  included, and notifies nobody; after loading or an error it publishes the same rows again.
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

- **Owner side:** All live metadata, retained baselines, parameter captures, and diagnostic scratch
  (capped at 64 KiB, 32 graph nodes, 64 fields, depth 8) are charged to the governor, using at most
  one quarter of ordinary owner capacity. Transient `MemoryAdmissionError` (`overCap: false`) keeps
  the last good rows and retries on a 1 s poll, reporting an error only after a 5 s grace window.
- **Client side:** Receiving stores (`owner/live-store.ts`) share a budget of `memoryLimitBytes` per
  client (`ProtocolClient.liveMemoryBytes`, by default the owner's default for the device), further
  bounded by `memoryBytes`. `owner/live-source.ts` compares a delivery with the last one in its
  encoded form and decodes only the rows that changed. Memory is charged before it is used and
  counted by `owner/live-bytes.ts`, an upper bound of the heap that `testing/live-memory.test.ts`
  measures. A delivery refused for what other live queries keep stays unacknowledged and waits in
  `owner/live-account.ts` for room, updates before first results. Rows of a custom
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
  packages/core/src/next/exec/result-retain.test.ts \
  packages/core/src/next/exec/retirement.test.ts
```
