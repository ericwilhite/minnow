/**
 * Exactly-once requests: the owner's per-client ledger of terminal outcomes (review finding 5).
 *
 * ## Identity
 * - A client has a `clientId` of 16 random bytes for its whole page lifetime. It keeps it across
 *   reconnects and owner changes; a reload is a new client.
 * - A client runs one or more engine **sessions** (`sessionId`, unique within the client: each has
 *   its own transaction state). A session's connection to the owner is a **generation**: it
 *   starts at 1 and a reconnect is the next one. A transaction lives in one generation.
 * - Each request carries `(clientId, sessionId, generation, sequence, sentAtMs, resolvedThrough)`
 *   and its `scope` (below); a retry resends them unchanged. Sequences are per client, increase as
 *   the client issues them, may arrive out of order, and may have gaps. The client keeps at most
 *   `MAX_OUTSTANDING_REQUESTS` unresolved, and one more for each open transaction that has none
 *   (`MAX_UNRESOLVED` in all). `resolvedThrough` is the highest S such that
 *   the client holds the outcome of every request ≤ S, or will never resend it and needs nothing
 *   kept for it: a read-only cursor whose rows have reached its caller, which may still be
 *   streaming, or an administration command that still runs (owner/sequence.ts "Rules").
 * - `unresolved` is there once the client's newest sequence is more than
 *   `MAX_OUTSTANDING_REQUESTS` past `resolvedThrough`: one old request (a write that waits for a
 *   transaction) then has many resolved ones behind it. It lists every unresolved sequence when
 *   the request was sent, in order; every other sequence up to its last is resolved, as those
 *   ≤ `resolvedThrough` are.
 * - `scope` is `transaction` for a statement the client sent inside an explicit transaction it
 *   opened (after BEGIN, before COMMIT or ROLLBACK), and `standalone` for everything else: an
 *   autocommit statement, BEGIN, COMMIT, ROLLBACK, a read. The client knows it; the owner cannot
 *   tell after a reconnect, when the transaction is gone.
 *
 * ## Admission (`RequestLedger.admit`), checked by the receiver before executing anything
 * - `expired`: `now − sentAtMs > CLIENT_RETRY_WINDOW_MS`. Never executed; the receiver answers
 *   `RequestExpiredError` (next/errors.ts).
 * - `stale`: the client has resolved the sequence (`resolvedThrough`, `unresolved`): it already
 *   has the outcome; a late duplicate is dropped, never executed.
 * - `window`: sequence > resolvedThrough + MAX_OUTSTANDING_REQUESTS and no `unresolved` lists it,
 *   or the list is longer than `MAX_UNRESOLVED`: a protocol violation.
 * - `inFlight`: the same request is executing: the duplicate waits for that execution's outcome.
 * - `duplicate`: the outcome is recorded: a committed write answers "already committed" with its
 *   original affected-row counts (RETURNING rows are not replayed: the duplicate gets counts
 *   only, and the outcome records whether the statement returned rows, so a caller that asked
 *   for them is told they are lost even when the duplicate no longer plans); a failure answers
 *   with the same error code.
 * - `sessionLost`: a `transaction`-scope request of a generation that has ended (and no outcome
 *   is held for it). Never executed: its transaction rolled back with the generation; the receiver
 *   answers `SessionLostError` (next/errors.ts).
 * - `execute`: first sight; run it.
 *
 * ## Outcomes by kind of request
 * - **Commit** (an autocommit write, or COMMIT): exactly once. A durable `committed` outcome
 *   (below), recorded once the commit is durable.
 * - **Statement inside an open transaction** (`transaction` scope): it changed the transaction's
 *   state, so running it twice would apply it twice. It records a `statement` (or `failed`)
 *   outcome, in memory only, keyed by its `(clientId, sessionId, generation)` (ruling R16.1). A
 *   duplicate gets it back instead of running again.
 * - **Standalone queries** (reads, including `SELECT nextval(...)`, and anything else that is not
 *   a commit) are **at-least-once** (ruling R16.2): they are `settle`d, which records nothing, so a
 *   retry runs them again. A `nextval` whose answer was lost is a sequence gap, which PostgreSQL
 *   allows. Only commits are exactly-once.
 * - **Failure**: a `failed` outcome, in memory only.
 *
 * ## Sessions (`endSession`, review A1-5 finding 2)
 * `endSession(clientId, sessionId, generation, nowMs)` closes that generation of that session (and any
 * earlier one): when the connection drops, the client's Web Lock is released, or the session is
 * closed. Its open transaction rolls back. Then:
 * - its `transaction`-scope requests leave `inFlight` and their outcomes are dropped; a late
 *   completion for them (`record` after the close) is ignored and never recorded, and a retry is
 *   `sessionLost`;
 * - its pending `standalone` requests are untouched: a commit in progress completes and records
 *   its durable outcome, so its retry gets `duplicate`;
 * - every other session of the client, and every other client, is untouched: their retry
 *   protection stays.
 * The owner ends every admitted request with `record` or `settle`, so nothing stays in flight.
 * The ledger remembers an ended generation for two windows: any request of it was sent before the
 * client saw that connection end (within the owner liveness timeout of `endSession`, far below a
 * window), so by then its retries are `expired`. A client is kept while it holds an end marker,
 * even one recorded before the client sent anything (its connection closed first).
 *
 * Final callback session IDs never recur. Their end markers carry the final request sequence
 * and are dropped once it is acknowledged: all old retries are then stale. Before the ACK,
 * these markers fit the outstanding sequence window. The final COMMIT stays standalone and
 * retryable. Other disconnected-session fences keep the existing two-window expiry.
 *
 * ## Durability and bounds
 * - Committed outcomes are durable: the commit's log frame carries the request (log-frame.ts
 *   `CommitFrameBody.request`), and the root's ledger checkpoints them (`globalLsn`, replay.ts).
 *   Failed outcomes live in memory only: after an owner restart a retried failure re-executes,
 *   which is safe because the failed attempt changed nothing.
 * - An outcome is kept until the client acknowledges it (`resolvedThrough`, `unresolved`) or
 *   `CLIENT_RETRY_WINDOW_MS` after it was recorded, whichever is first. Any retry the receiver
 *   accepts was sent within the window before now, and its original was recorded after it was
 *   sent, so its outcome is still present. A client with no outcome, no end marker and no request
 *   for a window is forgotten (`prune`, run on each hello and before each root checkpoint).
 *   So the ledger holds at most `MAX_UNRESOLVED` outcomes per active client.
 * - `unresolved` is not durable. After an owner restart the next request of a client that needs
 *   it carries it again, and no request the client has resolved is ever sent to the new owner.
 * - The clock is the device clock shared by the client's tab and the owner's worker. Setting the
 *   clock back by more than the window can make an expired retry look fresh: documented, not
 *   defended.
 */
export const CLIENT_RETRY_WINDOW_MS = 10 * 60 * 1000;
export const MAX_OUTSTANDING_REQUESTS = 256;
/** Unresolved requests of one client: a window, and as many again of open transactions ("Identity"). */
export const MAX_UNRESOLVED = 2 * MAX_OUTSTANDING_REQUESTS;

/** One generation of one engine session of a client. */
export interface SessionRef {
  readonly sessionId: string;
  /** 1 for the first connection; a reconnect is the next. */
  readonly generation: number;
}

export interface RequestIdentity extends SessionRef {
  /** Hex of the 16-byte client id. */
  readonly clientId: string;
  readonly sequence: number;
  readonly sentAtMs: number;
  readonly resolvedThrough: number;
  /** "Identity": the client's unresolved sequences in order; absent while they are close together. */
  readonly unresolved?: readonly number[];
  /** "Identity": `transaction` inside an explicit transaction the client opened. */
  readonly scope: "transaction" | "standalone";
}

export type Outcome =
  | {
      readonly kind: "committed";
      readonly lsn: number;
      readonly counts: Readonly<Record<string, number>>;
      /** Whether the committed statement returned rows (RETURNING), which the ledger does not keep. */
      readonly returning: boolean;
      /** Its command tag (`INSERT`, `COMMIT`, …): a duplicate is answered with it, planned or not. */
      readonly command: string;
      readonly recordedAtMs: number;
    }
  | { readonly kind: "failed"; readonly code: string; readonly recordedAtMs: number }
  /** A statement inside an open transaction: session-scoped, never durable. */
  | {
      readonly kind: "statement";
      readonly status: "ok" | "failed";
      readonly counts: Readonly<Record<string, number>>;
      /** Whether the statement returned rows (RETURNING), which the ledger does not keep. */
      readonly returning: boolean;
      /** Its command tag, for a duplicate's answer. */
      readonly command: string;
      readonly code?: string;
      readonly recordedAtMs: number;
    };

export type Admission =
  | { readonly kind: "execute" }
  | { readonly kind: "inFlight" }
  | { readonly kind: "duplicate"; readonly outcome: Outcome }
  | { readonly kind: "expired" | "stale" | "window" | "sessionLost" };

/** The durable form, in the manifest root (committed outcomes only). */
export interface ClientLedgerEntry {
  readonly clientId: string;
  readonly resolvedThrough: number;
  readonly outcomes: ReadonlyArray<{
    readonly sequence: number;
    readonly lsn: number;
    readonly counts: Readonly<Record<string, number>>;
    readonly recordedAtMs: number;
    readonly returning: boolean;
    readonly command: string;
  }>;
}

/** What a request or outcome belongs to: its session generation for `transaction` scope. */
interface Owner {
  readonly sessionId: string;
  readonly generation: number;
  readonly scope: "transaction" | "standalone";
}

interface Held {
  readonly outcome: Outcome;
  /** Null for outcomes restored from a checkpoint or replayed (committed, session-free). */
  readonly owner: Owner | null;
}

interface ClientState {
  resolvedThrough: number;
  /**
   * What the client's last `unresolved` lists said beyond `resolvedThrough`: a sequence up to
   * `through` that is not in `open` is resolved. Null once `resolvedThrough` says as much.
   */
  sparse: { through: number; open: ReadonlySet<number> } | null;
  lastSeenMs: number;
  readonly outcomes: Map<number, Held>;
  readonly inFlight: Map<number, Owner>;
  /** Per session: generations ≤ `generation` have ended, at `atMs`. */
  readonly ended: Map<string, { generation: number; atMs: number; terminalSequence?: number }>;
}

/** What a request says of its client's requests. */
type Acknowledgement = Pick<RequestIdentity, "sequence" | "resolvedThrough" | "unresolved">;

/** Whether the client has said that it resolved `sequence`. */
function resolved({ resolvedThrough, sparse }: ClientState, sequence: number): boolean {
  if (sequence <= resolvedThrough) return true;
  return sparse !== null && sequence <= sparse.through && !sparse.open.has(sequence);
}

/**
 * What the client has said so far, with one more `unresolved` list. Messages arrive in any order
 * and what is resolved stays so: a sequence stays open only if neither says it is resolved.
 */
function combined(client: ClientState, unresolved: readonly number[]): ClientState["sparse"] {
  const listed = new Set(unresolved),
    last = unresolved.at(-1) ?? 0,
    open = new Set<number>();
  const { sparse } = client;
  if (sparse !== null)
    for (const sequence of sparse.open)
      if (sequence > client.resolvedThrough && (sequence > last || listed.has(sequence)))
        open.add(sequence);
  for (const sequence of unresolved) if (!resolved(client, sequence)) open.add(sequence);
  return { through: Math.max(sparse?.through ?? 0, last), open };
}

export class RequestLedger {
  readonly #clients = new Map<string, ClientState>();

  /** Transient end markers, bounded by the outstanding sequence window for callbacks. */
  get endedSessionCount(): number {
    let count = 0;
    for (const client of this.#clients.values()) count += client.ended.size;
    return count;
  }

  #client(id: string, nowMs: number): ClientState {
    let client = this.#clients.get(id);
    if (client === undefined) {
      client = {
        resolvedThrough: 0,
        sparse: null,
        lastSeenMs: nowMs,
        outcomes: new Map(),
        inFlight: new Map(),
        ended: new Map(),
      };
      this.#clients.set(id, client);
    }
    return client;
  }

  admit(request: RequestIdentity, nowMs: number): Admission {
    if (nowMs - request.sentAtMs > CLIENT_RETRY_WINDOW_MS) return { kind: "expired" };
    const client = this.#client(request.clientId, nowMs);
    client.lastSeenMs = nowMs;
    this.#acknowledge(client, request);
    const known = this.#known(client, request);
    if (known !== null) return known;
    if (
      request.scope === "transaction" &&
      request.generation <= (client.ended.get(request.sessionId)?.generation ?? 0)
    )
      return { kind: "sessionLost" };
    client.inFlight.set(request.sequence, {
      sessionId: request.sessionId,
      generation: request.generation,
      scope: request.scope,
    });
    return { kind: "execute" };
  }

  /**
   * What `admit` would answer a request without admitting it, for a request the owner refuses
   * rather than runs (owner/server.ts `#refuseForReplacement`): the same checks in the same order,
   * expiry first, then stale and window against the recorded and the request's own
   * acknowledgements, the held outcome, the original in flight. `none` where `admit` would execute.
   * Reads only: no acknowledgement, no in-flight entry, nothing recorded.
   */
  peek(
    request: Pick<RequestIdentity, "clientId" | "sentAtMs"> & Acknowledgement,
    nowMs: number,
  ): Exclude<Admission, { kind: "execute" | "sessionLost" }> | { readonly kind: "none" } {
    if (nowMs - request.sentAtMs > CLIENT_RETRY_WINDOW_MS) return { kind: "expired" };
    return this.#known(this.#clients.get(request.clientId), request) ?? { kind: "none" };
  }

  /** Admission's checks after expiry that run nothing: stale, window, held, in flight. */
  #known(
    client: ClientState | undefined,
    { sequence, resolvedThrough, unresolved }: Acknowledgement,
  ): Exclude<Admission, { kind: "execute" | "expired" | "sessionLost" }> | null {
    if (sequence <= resolvedThrough || (client !== undefined && resolved(client, sequence)))
      return { kind: "stale" };
    const through = Math.max(client?.resolvedThrough ?? 0, resolvedThrough);
    if (
      unresolved === undefined
        ? sequence > through + MAX_OUTSTANDING_REQUESTS
        : unresolved.length > MAX_UNRESOLVED || !unresolved.includes(sequence)
    )
      return { kind: "window" };
    const held = client?.outcomes.get(sequence);
    if (held !== undefined) return { kind: "duplicate", outcome: held.outcome };
    if (client?.inFlight.has(sequence) === true) return { kind: "inFlight" };
    return null;
  }

  /**
   * The outcome recorded for a client's request, if the ledger still holds it. Reads only: no
   * admission, acknowledgement or in-flight entry. A request refused rather than run asks `peek`
   * instead, which applies admission's checks first.
   */
  recorded(clientId: string, sequence: number): Outcome | undefined {
    return this.#clients.get(clientId)?.outcomes.get(sequence)?.outcome;
  }

  /**
   * Ends an admitted request that records nothing (a standalone query: at-least-once, R16.2), so
   * a retry runs it again. Never for a statement inside an open transaction or a commit.
   */
  settle(clientId: string, sequence: number): void {
    this.#clients.get(clientId)?.inFlight.delete(sequence);
  }

  /**
   * Ends generations ≤ `generation` of one session of a client ("Sessions"): drops that session's
   * `transaction`-scope requests and outcomes; its standalone requests (commits in progress) and
   * every other session keep theirs.
   */
  endSession(
    clientId: string,
    sessionId: string,
    generation: number,
    nowMs: number,
    terminalSequence?: number,
  ): void {
    if (generation <= 0) return;
    // The client may have no entry yet: its connection closed before any request was admitted,
    // or an owner restart kept nothing for it. Its end marker is still needed: a delayed retry
    // of that generation's `transaction`-scope request must be `sessionLost`, not `execute`.
    const client = this.#client(clientId, nowMs);
    // A session ending is client activity: the client (and the marker) outlive it by a window.
    client.lastSeenMs = Math.max(client.lastSeenMs, nowMs);
    if (generation > (client.ended.get(sessionId)?.generation ?? 0))
      if (terminalSequence === undefined || !resolved(client, terminalSequence))
        client.ended.set(sessionId, {
          generation,
          atMs: nowMs,
          ...(terminalSequence === undefined ? {} : { terminalSequence }),
        });
    const ended = (owner: Owner | null) =>
      owner !== null &&
      owner.scope === "transaction" &&
      owner.sessionId === sessionId &&
      owner.generation <= generation;
    for (const [sequence, owner] of client.inFlight)
      if (ended(owner)) client.inFlight.delete(sequence);
    for (const [sequence, held] of client.outcomes)
      if (ended(held.owner)) client.outcomes.delete(sequence);
  }

  /**
   * Records the terminal outcome of an admitted request (a commit only once it is durable), and
   * returns whether it was kept. A completion that is no longer in flight is kept only if it is
   * a durable commit (replay records those too); otherwise it belongs to an ended generation (or
   * was never admitted) and is ignored ("Sessions").
   */
  record(clientId: string, sequence: number, outcome: Outcome): boolean {
    const client = this.#client(clientId, outcome.recordedAtMs);
    const owner = client.inFlight.get(sequence) ?? null;
    if (owner === null && outcome.kind !== "committed") return false;
    client.inFlight.delete(sequence);
    if (resolved(client, sequence)) return false;
    client.outcomes.set(sequence, { outcome, owner });
    return true;
  }

  #acknowledge(client: ClientState, { resolvedThrough, unresolved }: Acknowledgement): void {
    const newer = resolvedThrough > client.resolvedThrough;
    // A list past the bound is refused (`#known`), and nothing is kept of it.
    const list =
      unresolved === undefined || unresolved.length > MAX_UNRESOLVED ? undefined : unresolved;
    if (!newer && list === undefined) return;
    if (newer) client.resolvedThrough = resolvedThrough;
    if (list !== undefined) client.sparse = combined(client, list);
    if (client.sparse !== null && client.sparse.through <= client.resolvedThrough)
      client.sparse = null;
    // Terminal callback IDs are never reused. Once their final request is acknowledged,
    // every possible old retry is stale, so retain no per-callback tombstone forever.
    for (const [session, ended] of client.ended)
      if (ended.terminalSequence !== undefined && resolved(client, ended.terminalSequence))
        client.ended.delete(session);
    for (const sequence of client.outcomes.keys())
      if (resolved(client, sequence)) client.outcomes.delete(sequence);
  }

  /**
   * Drops outcomes older than the window, end markers older than two, and clients idle for a
   * window that hold neither: a client with an unexpired end marker stays, so the marker keeps
   * answering its ended generation's retries `sessionLost` for its whole life ("Sessions").
   */
  prune(nowMs: number): void {
    for (const [id, client] of this.#clients) {
      for (const [sequence, held] of client.outcomes)
        if (nowMs - held.outcome.recordedAtMs > CLIENT_RETRY_WINDOW_MS)
          client.outcomes.delete(sequence);
      for (const [sessionId, ended] of client.ended)
        if (nowMs - ended.atMs > 2 * CLIENT_RETRY_WINDOW_MS) client.ended.delete(sessionId);
      if (
        client.outcomes.size === 0 &&
        client.inFlight.size === 0 &&
        client.ended.size === 0 &&
        nowMs - client.lastSeenMs > CLIENT_RETRY_WINDOW_MS
      )
        this.#clients.delete(id);
    }
  }

  /** Outcomes held (for the bound). */
  get size(): number {
    let size = 0;
    for (const client of this.#clients.values()) size += client.outcomes.size;
    return size;
  }

  /** Requests admitted and not yet recorded or settled (an owner leak shows here). */
  get inFlight(): number {
    let count = 0;
    for (const client of this.#clients.values()) count += client.inFlight.size;
    return count;
  }

  /** The durable checkpoint: committed outcomes only. */
  checkpoint(): ClientLedgerEntry[] {
    return [...this.#clients].map(([clientId, client]) => ({
      clientId,
      resolvedThrough: client.resolvedThrough,
      outcomes: [...client.outcomes].flatMap(([sequence, { outcome }]) =>
        outcome.kind === "committed"
          ? [
              {
                sequence,
                lsn: outcome.lsn,
                counts: outcome.counts,
                recordedAtMs: outcome.recordedAtMs,
                returning: outcome.returning,
                command: outcome.command,
              },
            ]
          : [],
      ),
    }));
  }

  /** Rebuilds from a root checkpoint; replayed commit frames are then `record`ed in LSN order. */
  static restore(entries: readonly ClientLedgerEntry[], nowMs: number): RequestLedger {
    const ledger = new RequestLedger();
    for (const entry of entries) {
      const client = ledger.#client(entry.clientId, nowMs);
      client.resolvedThrough = entry.resolvedThrough;
      for (const outcome of entry.outcomes)
        client.outcomes.set(outcome.sequence, {
          outcome: {
            kind: "committed",
            lsn: outcome.lsn,
            counts: outcome.counts,
            returning: outcome.returning,
            command: outcome.command,
            recordedAtMs: outcome.recordedAtMs,
          },
          owner: null,
        });
    }
    return ledger;
  }
}
