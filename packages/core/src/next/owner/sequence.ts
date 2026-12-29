/**
 * The client's side of exactly-once (format/ledger.ts is the owner's): sequence allocation, the
 * `resolvedThrough` watermark, the outstanding window, and which requests may be resent after a
 * reconnect.
 *
 * ## Rules
 * - Sequences start at 1 and increase by one per request, in send order, for the client's whole
 *   page lifetime: across reconnects and owner changes.
 * - A seq is **resolved** when the client holds its terminal reply, or has failed it locally
 *   without ever sending it. (The public API's early `OutcomeUnknownError { reason:
 *   "unresponsive" }`, api.ts, leaves a write unresolved: its reply is still
 *   collected.) A read-only cursor is resolved once its frames reach its caller, while it still
 *   streams (client.ts `#releaseWatermark`): it is never resent from then on, and a read records
 *   no outcome, so the owner keeps nothing for it. One open cursor therefore never pins the
 *   watermark, and a loop that runs a statement per frame is not capped at the window.
 *   A session-free administration command (`checkIntegrity()`, `compact()`, …) is resolved while
 *   it still runs once other requests would wait for it (client.ts `#releaseAdministration`): the
 *   owner keeps nothing for it either, and its sequence is never sent again (below).
 * - `resolvedThrough` is the highest S with every seq ≤ S resolved. The owner uses it to drop
 *   outcomes the client holds (ledger `#acknowledge`).
 * - Window: at most `maxOutstanding` issued seqs are unresolved. Beyond it, the client queues new
 *   requests locally. It is their number that counts, not how far apart they are: a write that
 *   waits for an open transaction takes one place, however many statements that transaction runs
 *   meanwhile. Once a seq is more than `maxOutstanding` past `resolvedThrough`, `resolvedThrough`
 *   alone no longer says which outcomes the owner may drop, so requests carry the unresolved seqs
 *   themselves (`unresolved`; format/ledger.ts "Identity").
 * - An open transaction always has a place for one request (`issue(true)`, client.ts
 *   `#ownPlace`): whatever fills the window may be waiting for that transaction to end.
 * - Expiry: a retry sent more than the retry window after its original is refused by the owner
 *   with `RequestExpiredError` (next/errors.ts), never answered from the ledger; that error says
 *   the original may have committed. The client resolves the seq on that reply. It has no expiry
 *   timer of its own that would fail a request without a reply.
 *
 * ## Resendable (protocol.ts "Exactly-once")
 * A request is resendable when running it on a fresh connection means what it meant when sent:
 * - statements and writes on session 0 while session 0 is known idle: no transaction open, and no
 *   earlier session-0 request unresolved that may change that (its kind is not `other`: see
 *   `classifyStatementText`), since it could have been `BEGIN`. Concurrent autocommit statements stay resendable;
 * - session-free `prepare`, `subscribe` and `admin`; session-bound inspection follows
 *   the same known-idle rule as statements. A session-free administration command goes under a
 *   new sequence instead of its old one (client.ts `#reissue`); one that changes the store
 *   (`compact`, `reindex`, `migrate`) is not resendable, and the client fails it itself.
 * Everything that depends on session state is not: statements and writes in sessions ≥ 1, or in
 * session 0 inside (or possibly inside) a transaction; `begin`, `commit`, `rollback`. On a new
 * connection, a non-resendable request is answered from the ledger if it committed, and is
 * otherwise refused with `SessionLostError`, untouched.
 *
 * Resendable is about meaning, not about exactly-once: a resendable query is still
 * at-least-once (outcomes.ts). Only commits are exactly-once.
 */
import { MAX_OUTSTANDING_REQUESTS } from "../format/ledger.js";
import { quoteContinuation } from "../../quote-continuation.js";
import type { PreparedStatementKind, Request, TransactionState } from "./protocol.js";

export class RequestSequencer {
  readonly #maxOutstanding: number;
  #next = 1;
  /** Issued and not resolved, oldest first (a Set keeps its insertion order). */
  readonly #unresolved = new Set<number>();
  /** Kept as a number, since every request reads it: in Firefox an iterator over the set, made
   * for each read, slows the deletions after it. */
  #resolvedThrough = 0;

  constructor(maxOutstanding: number = MAX_OUTSTANDING_REQUESTS) {
    if (!Number.isSafeInteger(maxOutstanding) || maxOutstanding < 1)
      throw new RangeError("maxOutstanding must be a positive integer");
    this.#maxOutstanding = maxOutstanding;
  }

  get resolvedThrough(): number {
    return this.#resolvedThrough;
  }

  /**
   * Every unresolved seq in order, for a request's header, or null while `resolvedThrough` says
   * enough: no issued seq is more than `maxOutstanding` past it.
   */
  get unresolved(): readonly number[] | null {
    return this.#next - 1 > this.resolvedThrough + this.#maxOutstanding
      ? [...this.#unresolved]
      : null;
  }

  get maxOutstanding(): number {
    return this.#maxOutstanding;
  }

  /** Remaining places before `canIssue` turns false (0 when the window is full). */
  get remainingWindow(): number {
    return Math.max(0, this.#maxOutstanding - this.#unresolved.size);
  }

  /** Issued seqs not yet resolved. */
  get outstanding(): number {
    return this.#unresolved.size;
  }

  /** Whether `issue` would succeed now. */
  get canIssue(): boolean {
    return this.#unresolved.size < this.#maxOutstanding;
  }

  /**
   * The next seq, or null when the window is full (queue the request locally). `ownPlace`: a
   * request of an open transaction that has none in flight, which goes past a full window. The
   * ledger takes as many of those again as the window holds (format/ledger.ts `MAX_UNRESOLVED`).
   */
  issue(ownPlace = false): number | null {
    if (!this.canIssue && !(ownPlace && this.#unresolved.size < 2 * this.#maxOutstanding))
      return null;
    const seq = this.#next++;
    this.#unresolved.add(seq);
    return seq;
  }

  /** Marks `seq` resolved. Idempotent; throws for a seq never issued. */
  resolve(seq: number): void {
    if (!Number.isSafeInteger(seq) || seq < 1 || seq >= this.#next)
      throw new RangeError(`Sequence ${String(seq)} was never issued`);
    this.#unresolved.delete(seq);
    if (this.#unresolved.size === 0) this.#resolvedThrough = this.#next - 1;
    else while (!this.#unresolved.has(this.#resolvedThrough + 1)) this.#resolvedThrough++;
  }
}

/** What the client knows about session 0 when it sends a request. */
export interface DefaultSessionView {
  /** Session 0's transaction state from the latest `done.summary.transaction`. */
  readonly transaction: TransactionState;
  /** Session-0 requests sent, unresolved, for which `mayControlTransaction` was true. */
  readonly unresolvedControl: number;
}

/** Whether `request` (its header aside) is resendable. See the module comment. */
export function isResendable(
  request: { readonly t: Request["t"]; readonly session?: number; readonly op?: string },
  defaultSession: DefaultSessionView,
): boolean {
  const idle =
    request.session === 0 &&
    defaultSession.transaction === "idle" &&
    defaultSession.unresolvedControl === 0;
  switch (request.t) {
    case "subscribe":
    case "keyChangesOpen":
      return true;
    case "admin":
      // Portable handles and a replacement finish belong to one connection generation.
      // A lost reply must never replay an import or bind a stream to a different snapshot.
      if (request.op?.startsWith("snapshot") === true) return false;
      // Mutating DDL/index/compaction admin commands are not recorded in the request ledger, so
      // resending them on a new connection would execute them twice instead of reporting unknown outcome.
      if (request.op === "migrate" || request.op === "reindex" || request.op === "compact")
        return false;
      // Inspection reads session 0 only when no transaction state can have changed.
      return request.session === undefined || idle;
    case "prepare":
      return request.session === undefined || idle;
    case "begin":
    case "commit":
    case "rollback":
      return false;
    case "statement":
    case "write":
      return idle;
  }
}

/**
 * A statement's effect on its session's transaction (protocol.ts `PreparedStatementKind`), or
 * `unknown` when the client cannot tell: more than one statement, or text it cannot lex.
 */
export type StatementKind = PreparedStatementKind | "unknown";

const BLANK = /\s+|--[^\n\r]*/uy;
const WORD = /[A-Za-z_][A-Za-z0-9_]*/uy;
const DOLLAR_TAG = /\$(?:[A-Za-z_][A-Za-z0-9_]*)?\$/uy;

/** The index after what the sticky `pattern` matches at `index`: `index` when it does not. */
function after(pattern: RegExp, sql: string, index: number): number {
  pattern.lastIndex = index;
  return pattern.test(sql) ? pattern.lastIndex : index;
}

/**
 * The index after the closing `quote` of the text that starts at `index` (a doubled one is text),
 * or -1 when nothing closes it.
 */
function quoteEnd(sql: string, quote: string, index: number): number {
  for (;;) {
    const end = sql.indexOf(quote, index);
    if (end < 0) return end;
    if (sql[end + 1] !== quote) return end + 1;
    index = end + 2;
  }
}

/** The same for an escape string, where a backslash escapes and another constant may continue it. */
function escapeStringEnd(sql: string, index: number): number {
  while (index < sql.length) {
    const c = sql[index];
    if (c === "\\" || (c === "'" && sql[index + 1] === "'")) index += 2;
    else if (c === "'") {
      const continued = quoteContinuation(sql, index + 1);
      if (continued < 0) return index + 1;
      index = continued + 1;
    } else index++;
  }
  return -1;
}

/** The index after the bracketed comment that starts at `index`, or -1 when it stays open. */
function commentEnd(sql: string, index: number): number {
  let depth = 0;
  while (index < sql.length) {
    const opens = sql.startsWith("/*", index);
    if (opens || sql.startsWith("*/", index)) {
      depth += opens ? 1 : -1;
      index += 2;
      if (depth === 0) return index;
    } else index++;
  }
  return -1;
}

/**
 * The front end's lexical rules (engine/query.ts `tokenize`, `normalizeSql`), as far as finding
 * the leading keyword and statement separators needs: whitespace; `--` comments to the end of the
 * line (a line feed or a carriage return); bracketed comments, nested as the front end and
 * PostgreSQL nest them (`/* a /* b * / c * /` is one comment); string
 * literals `'…'` (`''` escapes), `E'…'` (backslash escapes) and `$tag$…$tag$`; quoted identifiers
 * `"…"`, which the front end routes like keywords when they spell one; bare identifiers.
 *
 * The tokens in order: a word or quoted identifier in upper case, anything else as null. Returns
 * null for a text with a statement separator, and for one the front end would refuse to lex (an
 * unterminated literal or comment).
 */
function lex(sql: string): Array<string | null> | null {
  const tokens: Array<string | null> = [];
  let i = 0;
  while (i < sql.length) {
    const c = sql[i] ?? "";
    if (c === ";") return null;
    let end = sql.startsWith("/*", i) ? commentEnd(sql, i) : after(BLANK, sql, i);
    if (end === i) {
      let word = "";
      if (c === "'") end = quoteEnd(sql, c, i + 1);
      else if (c === '"') {
        end = quoteEnd(sql, c, i + 1);
        word = sql.slice(i + 1, end - 1).replaceAll('""', '"');
      } else if ((c === "E" || c === "e") && sql[i + 1] === "'") end = escapeStringEnd(sql, i + 2);
      else if (c === "$") {
        const tag = sql.slice(i, after(DOLLAR_TAG, sql, i));
        const close = tag === "" ? i + 1 : sql.indexOf(tag, i + tag.length);
        end = close < 0 ? close : close + tag.length;
      } else {
        end = after(WORD, sql, i);
        word = sql.slice(i, end);
        if (end === i) end++;
      }
      tokens.push(word === "" ? null : word.toUpperCase());
    }
    if (end < 0) return null;
    i = end;
  }
  return tokens;
}

/**
 * Kinds of recently classified texts. An application repeats a few statement texts (a bulk
 * load sends one INSERT text thousands of times), and lexing a long text is linear, so each
 * repeat is a lookup instead. The kind is a function of the text alone. Bounded by entries and
 * by the code units of the texts it holds; a text longer than `KIND_CACHE_TEXT`, or with fewer
 * than one token per `KIND_CACHE_UNITS_PER_TOKEN` code units, is not kept.
 */
const kinds = new Map<string, { readonly key: string; readonly kind: StatementKind }>();
let kindChars = 0;
const KIND_CACHE_ENTRIES = 64;
const KIND_CACHE_CHARS = 1 << 20;
const KIND_CACHE_TEXT = 1 << 18;
const KIND_CACHE_UNITS_PER_TOKEN = 64;

/**
 * What SQL `text` does to its session's transaction, classified as the front end routes it
 * (engine/query.ts `compileStatement`, `parseTransactionStatement`): BEGIN, START [TRANSACTION]
 * → `begin`; COMMIT, END → `commit`; ROLLBACK, ABORT → `rollback`; ROLLBACK [WORK |
 * TRANSACTION] TO, SAVEPOINT, RELEASE → `savepoint`; any other leading word → `other`. Text with a statement separator
 * other than one trailing `;` (the front end strips exactly one) is `unknown`, as is text the
 * front end could not lex. The suite `owner-statement-kind.test.ts` checks it against the front
 * end itself. Prepared statements take their kind from the owner instead (`Prepared`).
 */
export function classifyStatementText(text: string): StatementKind {
  const cached = kinds.get(text);
  if (cached !== undefined) {
    // Most recently used last, so eviction drops the stalest text. Re-inserted under the cache's
    // own key: `set` with the caller's equal string would store the caller's string instead.
    kinds.delete(text);
    kinds.set(cached.key, cached);
    return cached.kind;
  }
  const [kind, tokens] = classify(text);
  // Cache only when lexing costs more than the detached copy and lookup on a repeat: texts with
  // few tokens for their length (such as a long literal or comment) lex about as fast as copying.
  if (text.length <= KIND_CACHE_TEXT && tokens * KIND_CACHE_UNITS_PER_TOKEN >= text.length) {
    const key = detached(text);
    kinds.set(key, { key, kind });
    kindChars += key.length;
    for (const [old] of kinds) {
      if (kinds.size <= KIND_CACHE_ENTRIES && kindChars <= KIND_CACHE_CHARS) break;
      kinds.delete(old);
      kindChars -= old.length;
    }
  }
  return kind;
}

/**
 * A copy of `text` that holds no reference to another string. JS engines may represent a substring
 * as a view of its source (V8 sliced strings, JSC ropes), so a cached view would retain the entire
 * source string. Building character by character and flattening breaks that retention in both V8
 * and JavaScriptCore; lone surrogates iterate as themselves, so the copy is exact for any UTF-16.
 * Only texts dense in tokens are copied (`KIND_CACHE_UNITS_PER_TOKEN`), where lexing costs more
 * than this loop.
 */
function detached(text: string): string {
  let copy = "";
  for (const character of text) copy += character;
  copy.charCodeAt(0);
  return copy;
}

function classify(text: string): readonly [StatementKind, number] {
  const tokens = lex(text.trim().replace(/;$/u, "").trim());
  return [kindOf(tokens), tokens?.length ?? 0];
}

function kindOf(tokens: ReadonlyArray<string | null> | null): StatementKind {
  if (tokens === null) return "unknown";
  switch (tokens[0]) {
    case "BEGIN":
    case "START":
      return "begin";
    case "COMMIT":
    case "END":
      return "commit";
    case "ABORT":
      return "rollback";
    case "ROLLBACK": {
      // ROLLBACK [WORK | TRANSACTION] TO [SAVEPOINT] name undoes to a savepoint; the front end
      // accepts only the bare spelling and refuses the others, but none of them ends the
      // transaction, so none is a rollback.
      const next = tokens[1] === "WORK" || tokens[1] === "TRANSACTION" ? tokens[2] : tokens[1];
      return next === "TO" ? "savepoint" : "rollback";
    }
    case "SAVEPOINT":
    case "RELEASE":
      return "savepoint";
    default:
      return "other";
  }
}

/**
 * Whether SQL `text` may open, end or change a transaction (`classifyStatementText` is not
 * `other`): such a request is not resendable on session 0 while it is unresolved.
 */
export function mayControlTransaction(text: string): boolean {
  return classifyStatementText(text) !== "other";
}
