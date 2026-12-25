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
 *   "unresponsive" }`, api.ts, increment 3, leaves a write unresolved: its reply is still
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

  constructor(maxOutstanding: number = MAX_OUTSTANDING_REQUESTS) {
    if (!Number.isSafeInteger(maxOutstanding) || maxOutstanding < 1)
      throw new RangeError("maxOutstanding must be a positive integer");
    this.#maxOutstanding = maxOutstanding;
  }

  get resolvedThrough(): number {
    const oldest = this.#unresolved.values().next();
    return (oldest.done === true ? this.#next : oldest.value) - 1;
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
  switch (request.t) {
    case "prepare":
      return (
        request.session === undefined ||
        (request.session === 0 &&
          defaultSession.transaction === "idle" &&
          defaultSession.unresolvedControl === 0)
      );
    case "subscribe":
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
      return (
        request.session === undefined ||
        (request.session === 0 &&
          defaultSession.transaction === "idle" &&
          defaultSession.unresolvedControl === 0)
      );
    case "begin":
    case "commit":
    case "rollback":
      return false;
    case "statement":
    case "write":
      return (
        request.session === 0 &&
        defaultSession.transaction === "idle" &&
        defaultSession.unresolvedControl === 0
      );
  }
}

/**
 * A statement's effect on its session's transaction (protocol.ts `PreparedStatementKind`), or
 * `unknown` when the client cannot tell: more than one statement, or text it cannot lex.
 */
export type StatementKind = PreparedStatementKind | "unknown";

type Token =
  | { readonly kind: "word"; readonly upper: string }
  | { readonly kind: "semicolon" }
  | { readonly kind: "other" };

/**
 * The front end's lexical rules (engine/query.ts `tokenize`, `normalizeSql`), as far as finding
 * the leading keyword and statement separators needs: whitespace; `--` comments to the end of the
 * line (a line feed or a carriage return); bracketed comments, nested as the front end and
 * PostgreSQL nest them (`/* a /* b * / c * /` is one comment); string
 * literals `'…'` (`''` escapes), `E'…'` (backslash escapes) and `$tag$…$tag$`; quoted identifiers
 * `"…"`, which the front end routes like keywords when they spell one; bare identifiers. Returns
 * null for text the front end would refuse to lex (an unterminated literal or comment).
 */
function lex(sql: string): Token[] | null {
  const tokens: Token[] = [];
  let i = 0;
  const n = sql.length;
  while (i < n) {
    const c = sql[i] ?? "";
    if (/\s/u.test(c)) {
      i++;
    } else if ((c === "E" || c === "e") && sql[i + 1] === "'") {
      i += 2;
      for (;;) {
        if (i >= n) return null;
        const d = sql[i];
        if (d === "'" && sql[i + 1] === "'") i += 2;
        else if (d === "'") {
          const continued = quoteContinuation(sql, i + 1);
          if (continued >= 0) {
            i = continued + 1;
            continue;
          }
          i++;
          break;
        } else if (d === "\\") i += 2;
        else i++;
      }
      tokens.push({ kind: "other" });
    } else if (/[A-Za-z_]/u.test(c)) {
      const begin = i++;
      while (i < n && /[A-Za-z0-9_]/u.test(sql[i] ?? "")) i++;
      tokens.push({ kind: "word", upper: sql.slice(begin, i).toUpperCase() });
    } else if (c === "'" || c === '"') {
      i++;
      let text = "";
      for (;;) {
        if (i >= n) return null;
        if (sql[i] === c && sql[i + 1] === c) {
          text += c;
          i += 2;
        } else if (sql[i] === c) {
          i++;
          break;
        } else text += sql[i++] ?? "";
      }
      tokens.push(c === '"' ? { kind: "word", upper: text.toUpperCase() } : { kind: "other" });
    } else if (c === "$") {
      const tag = /^\$([A-Za-z_][A-Za-z0-9_]*)?\$/u.exec(sql.slice(i));
      if (tag !== null) {
        const close = sql.indexOf(tag[0], i + tag[0].length);
        if (close < 0) return null;
        i = close + tag[0].length;
      } else {
        i++;
        while (i < n && /\d/u.test(sql[i] ?? "")) i++;
      }
      tokens.push({ kind: "other" });
    } else if (sql.startsWith("--", i)) {
      i += 2;
      while (i < n && sql[i] !== "\n" && sql[i] !== "\r") i++;
    } else if (sql.startsWith("/*", i)) {
      let depth = 0;
      do {
        if (i >= n) return null;
        if (sql.startsWith("/*", i)) {
          depth++;
          i += 2;
        } else if (sql.startsWith("*/", i)) {
          depth--;
          i += 2;
        } else i++;
      } while (depth > 0);
    } else if (c === ";") {
      tokens.push({ kind: "semicolon" });
      i++;
    } else {
      tokens.push({ kind: "other" });
      i++;
    }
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
  // Kept only when lexing cost more than the copy and lookup a repeat costs instead: a text
  // with few tokens for its length (a long literal or comment) lexes about as fast as it copies
  // (#151 re-review, P2: unique 200k-unit dollar-quoted texts paid the copy every time).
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
 * A copy of `text` that holds no reference to another string. An engine may represent a
 * substring as a view of its source (V8's sliced strings), and a cached view would keep the whole
 * source alive: eight 38-unit slices of 4 MiB strings held 32 MiB on Node 24 (#151 review, P1).
 * Built a character at a time, then flattened: a joined-and-sliced copy still kept its source on
 * a warmed JavaScriptCore (#151 third review, P1: 30 MiB in Bun 1.4.4). Lone surrogates iterate
 * as themselves, so the copy is exact for any UTF-16. Only texts dense in tokens are copied
 * (`KIND_CACHE_UNITS_PER_TOKEN`), where lexing costs more than this loop.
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

function kindOf(tokens: Token[] | null): StatementKind {
  if (tokens === null) return "unknown";
  if (tokens.some((token) => token.kind === "semicolon")) return "unknown";
  const first = tokens[0];
  if (first?.kind !== "word") return "other";
  switch (first.upper) {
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
      let next = tokens[1];
      if (next?.kind === "word" && (next.upper === "WORK" || next.upper === "TRANSACTION"))
        next = tokens[2];
      return next?.kind === "word" && next.upper === "TO" ? "savepoint" : "rollback";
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
