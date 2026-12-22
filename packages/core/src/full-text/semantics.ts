/**
 * Full-text search primitives: the tokenizer, the query grammar, and the BM25 scorer.
 *
 * The tokenizer is deliberately hand-rolled rather than `Intl.Segmenter`: segmentation output
 * must be identical across browsers, ICU versions, and time, because phase-2 persists tokens in
 * a multi-tab shared index — an environment-varying tokenizer would silently split one logical
 * index into two vocabularies. Any change to tokenization must bump `FTS_TOKENIZER_VERSION`;
 * a persisted index stamped with another version reads as absent and rebuilds.
 *
 * The scorer takes only integers (term frequency, document length, document frequency, document
 * count, total token count), so the row and columnar executors produce bit-identical scores no
 * matter what order they accumulate in. Keep it that way: never feed it a running float.
 */

import { assertWellFormedString } from "../block-format/unicode.js";
import {
  MAX_FTS_QUERY_CHARACTERS as IMPORTED_MAX_FTS_QUERY_CHARACTERS,
  MAX_FTS_QUERY_TERMS as IMPORTED_MAX_FTS_QUERY_TERMS,
  MAX_FTS_TOKENS_PER_DOCUMENT as IMPORTED_MAX_FTS_TOKENS_PER_DOCUMENT,
  MAX_INDEXED_STRING_CHARACTERS as IMPORTED_MAX_INDEXED_STRING_CHARACTERS,
} from "./limits.js";

const MAX_FTS_QUERY_CHARACTERS = IMPORTED_MAX_FTS_QUERY_CHARACTERS;
const MAX_FTS_QUERY_TERMS = IMPORTED_MAX_FTS_QUERY_TERMS;
const MAX_FTS_TOKENS_PER_DOCUMENT = IMPORTED_MAX_FTS_TOKENS_PER_DOCUMENT;
const MAX_INDEXED_STRING_CHARACTERS = IMPORTED_MAX_INDEXED_STRING_CHARACTERS;
/** Whole visible corpus, before filtering; one frequency per query term. */
export interface FtsStats {
  docCount: number;
  totalTokens: number;
  dfByTerm: number[];
}
export const FTS_RENDER_VERSION = 1;
export const FTS_SCORER_VERSION = 1;

export const FTS_TOKENIZER_VERSION = 1;

/** BM25 constants — the standard defaults. */
const BM25_K1 = 1.2;
const BM25_B = 0.75;

const MAX_TOKEN_LENGTH = 32;

const TOKEN_RUN = /[\p{L}\p{N}]+/gu;
const QUERY_WHITESPACE = /\s/u;
// Script_Extensions rather than Script: shared marks like the katakana prolonged sound mark
// (U+30FC, script Common) must stay inside the kana run they extend.
const CJK =
  /[\p{Script_Extensions=Han}\p{Script_Extensions=Hiragana}\p{Script_Extensions=Katakana}]/u;

/** One parsed query term; `prefix` terms match any token they prefix. */
export interface FtsQueryTerm {
  readonly term: string;
  readonly prefix: boolean;
}

function pushToken(tokens: string[], token: string): void {
  if (tokens.length >= MAX_FTS_TOKENS_PER_DOCUMENT) return;
  tokens.push(token.length > MAX_TOKEN_LENGTH ? token.slice(0, MAX_TOKEN_LENGTH) : token);
}

/**
 * Splits one normalized run into tokens: contiguous CJK subsequences emit character bigrams
 * (a single character when alone), everything else stays one token. Bigrams give usable CJK
 * search without a dictionary while staying fully deterministic.
 */
function emitRun(tokens: string[], run: string): void {
  if (!CJK.test(run)) {
    pushToken(tokens, run);
    return;
  }
  let start = 0;
  while (start < run.length) {
    const first = String.fromCodePoint(run.codePointAt(start) ?? 0);
    const isCjk = CJK.test(first);
    let end = start + first.length;
    let previous = first;
    let count = 1;
    while (end < run.length) {
      const current = String.fromCodePoint(run.codePointAt(end) ?? 0);
      if (CJK.test(current) !== isCjk) break;
      if (isCjk) pushToken(tokens, previous + current);
      previous = current;
      count++;
      end += current.length;
    }
    if (isCjk) {
      if (count === 1) pushToken(tokens, first);
    } else pushToken(tokens, run.slice(start, end));
    start = end;
  }
}

/**
 * Raised when a single FTS document cell exceeds `MAX_INDEXED_STRING_CHARACTERS`.
 * Extends `RangeError` so direct `tokenize()` / `ftsValue()` callers checking `instanceof RangeError`
 * remain unaffected, while query executors catch only this error so genuine `RangeError`s
 * (stack overflows, `ExpressionMemoryError`, out-of-range typed-array bugs) are never swallowed.
 */
export class FtsValueTooLargeError extends RangeError {
  constructor(maxCharacters = MAX_INDEXED_STRING_CHARACTERS) {
    super(`Full-text values cannot exceed ${String(maxCharacters)} characters`);
    this.name = "FtsValueTooLargeError";
  }
}

/** Tokenizes one cell's text: NFKC, locale-independent lowercase, letter/number runs. */
export function tokenize(text: string): string[] {
  const len = text.length;
  if (len > MAX_INDEXED_STRING_CHARACTERS) {
    throw new FtsValueTooLargeError(MAX_INDEXED_STRING_CHARACTERS);
  }
  // Pure-ASCII fast path: ASCII (< 0x80) is always well-formed UTF-16, invariant under NFKC,
  // never CJK, and its [\p{L}\p{N}] class is exact [0-9A-Za-z]. Any code unit >= 0x80 falls
  // back to the full Unicode pipeline below.
  const tokens: string[] = [];
  let i = 0;
  let ascii = true;
  while (i < len) {
    const c = text.charCodeAt(i);
    if (c >= 0x80) {
      ascii = false;
      break;
    }
    if ((c >= 97 && c <= 122) || (c >= 48 && c <= 57) || (c >= 65 && c <= 90)) {
      const start = i;
      let hasUpper = c >= 65 && c <= 90;
      i++;
      while (i < len) {
        const ch = text.charCodeAt(i);
        if (ch >= 0x80) {
          ascii = false;
          break;
        }
        if ((ch >= 97 && ch <= 122) || (ch >= 48 && ch <= 57)) {
          i++;
        } else if (ch >= 65 && ch <= 90) {
          hasUpper = true;
          i++;
        } else {
          break;
        }
      }
      if (!ascii) break;
      if (tokens.length < MAX_FTS_TOKENS_PER_DOCUMENT) {
        const end = i - start > MAX_TOKEN_LENGTH ? start + MAX_TOKEN_LENGTH : i;
        const slice = text.slice(start, end);
        tokens.push(hasUpper ? slice.toLowerCase() : slice);
      }
    } else {
      i++;
    }
  }
  if (ascii) return tokens;

  assertWellFormedString(text, "Full-text value");
  tokens.length = 0;
  const normalized = text.normalize("NFKC").toLowerCase();
  for (const match of normalized.matchAll(TOKEN_RUN)) {
    emitRun(tokens, match[0]);
    if (tokens.length >= MAX_FTS_TOKENS_PER_DOCUMENT) break;
  }
  return tokens;
}

/** Precompiled ASCII-only query term matcher for zero-allocation UTF-8 byte scanning. */
export interface AsciiFtsQuery {
  readonly terms: readonly Uint8Array[];
  readonly prefix: Uint8Array;
  /** For each lowercase ASCII byte 0..127, bitmask of query term indices starting with that byte. */
  readonly firstByteMask: Uint32Array;
}

/** Returns a compiled ASCII byte matcher when all query terms are pure ASCII and <= 32 terms. */
export function compileAsciiFtsQuery(terms: readonly FtsQueryTerm[]): AsciiFtsQuery | null {
  if (terms.length > 32) return null;
  const encoded: Uint8Array[] = [];
  const prefix = new Uint8Array(terms.length);
  const firstByteMask = new Uint32Array(128);
  for (let t = 0; t < terms.length; t++) {
    const q = terms[t];
    if (q === undefined) return null;
    const s = q.term;
    if (s.length === 0) return null;
    const bytes = new Uint8Array(s.length);
    for (let j = 0; j < s.length; j++) {
      const code = s.charCodeAt(j);
      if (code >= 0x80) return null;
      bytes[j] = code;
    }
    encoded.push(bytes);
    prefix[t] = q.prefix ? 1 : 0;
    const b0 = bytes[0] ?? 0;
    firstByteMask[b0] = (firstByteMask[b0] ?? 0) | (1 << t);
  }
  return { terms: encoded, prefix, firstByteMask };
}

/**
 * Scans one UTF-8 text cell directly without decoding strings or allocating token arrays.
 * Returns the cell's token count when every byte is pure ASCII (`< 0x80`), or `-1` if any
 * non-ASCII byte is encountered (caller must fall back to full UTF-8 decode + `tokenize()`).
 * When `frequencies` is provided, increments per-term counts; always returns matched term bitmask
 * in `outMask[0]` if provided.
 */
export function scanAsciiUtf8Cell(
  bytes: Uint8Array,
  start: number,
  end: number,
  query: AsciiFtsQuery,
  frequencies: Int32Array | null,
  outMask?: Int32Array,
): number {
  const byteLen = end - start;
  /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
  if (byteLen > MAX_INDEXED_STRING_CHARACTERS) {
    // Only throw if pure ASCII (where byte length === UTF-16 code unit length); non-ASCII may be
    // shorter in UTF-16 and must check character length after UTF-8 decoding.
    for (let p = start; p < end; p++) {
      if ((bytes[p] as number) >= 0x80) return -1;
    }
    throw new FtsValueTooLargeError(MAX_INDEXED_STRING_CHARACTERS);
  }
  const firstByteMask = query.firstByteMask;
  const termBytes = query.terms;
  const termPrefix = query.prefix;
  let cellTokens = 0;
  let mask = outMask !== undefined ? (outMask[0] as number) : 0;
  let p = start;
  while (p < end) {
    const b = bytes[p] as number;
    if (b >= 0x80) return -1;
    if ((b >= 97 && b <= 122) || (b >= 48 && b <= 57) || (b >= 65 && b <= 90)) {
      const rStart = p;
      const firstLower = b >= 65 && b <= 90 ? b | 32 : b;
      p++;
      while (p < end) {
        const c = bytes[p] as number;
        if (c >= 0x80) return -1;
        if ((c >= 97 && c <= 122) || (c >= 48 && c <= 57) || (c >= 65 && c <= 90)) {
          p++;
        } else {
          break;
        }
      }
      if (cellTokens < MAX_FTS_TOKENS_PER_DOCUMENT) {
        cellTokens++;
        let cand = firstByteMask[firstLower] as number;
        if (cand !== 0) {
          const rawLen = p - rStart;
          const tokLen = rawLen > MAX_TOKEN_LENGTH ? MAX_TOKEN_LENGTH : rawLen;
          while (cand !== 0) {
            const lsb = cand & -cand;
            const t = 31 - Math.clz32(lsb);
            cand ^= lsb;
            const tb = termBytes[t] as Uint8Array;
            const tLen = tb.length;
            const isPref = (termPrefix[t] as number) !== 0;
            if (isPref ? tokLen >= tLen : tokLen === tLen) {
              let eq = true;
              for (let j = 1; j < tLen; j++) {
                const cb = bytes[rStart + j] as number;
                const lb = cb >= 65 && cb <= 90 ? cb | 32 : cb;
                if (lb !== (tb[j] as number)) {
                  eq = false;
                  break;
                }
              }
              if (eq) {
                mask |= lsb;
                if (frequencies !== null) frequencies[t] = (frequencies[t] as number) + 1;
              }
            }
          }
        }
      }
    } else {
      p++;
    }
  }
  /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
  if (outMask !== undefined) outMask[0] = mask;
  return cellTokens;
}

/**
 * Parses a query: whitespace-separated chunks, each tokenized with the document pipeline; a
 * chunk ending in `*` marks its last produced token as a prefix term. Zero terms means the
 * query matches nothing.
 */
export function tokenizeQuery(query: string): FtsQueryTerm[] {
  if (query.length > MAX_FTS_QUERY_CHARACTERS) {
    throw new RangeError(
      `Full-text queries cannot exceed ${String(MAX_FTS_QUERY_CHARACTERS)} characters`,
    );
  }
  assertWellFormedString(query, "Full-text query");
  const terms: FtsQueryTerm[] = [];
  let cursor = 0;
  while (cursor < query.length) {
    while (cursor < query.length && QUERY_WHITESPACE.test(query[cursor] ?? "")) cursor += 1;
    const start = cursor;
    while (cursor < query.length && !QUERY_WHITESPACE.test(query[cursor] ?? "")) cursor += 1;
    if (cursor === start) continue;
    const prefix = query[cursor - 1] === "*";
    const tokens = tokenize(query.slice(start, prefix ? cursor - 1 : cursor));
    for (let index = 0; index < tokens.length; index += 1) {
      const term = tokens[index];
      if (term === undefined) continue;
      terms.push({ term, prefix: prefix && index === tokens.length - 1 });
      // Every caller rejects above 32. Stop before adversarial whitespace can allocate a terms
      // array proportional to the input; the 33rd item is all validation needs to see.
      if (terms.length > MAX_FTS_QUERY_TERMS) return terms;
    }
  }
  return terms;
}

export function termMatches(token: string, term: FtsQueryTerm): boolean {
  return term.prefix ? token.startsWith(term.term) : token === term.term;
}

/**
 * Compile-time cap on query terms: the columnar fast path packs per-term presence into one
 * 32-bit mask per dictionary entry.
 */
/** Validation without a process-wide cache; native callers own and charge parsed terms. */
export function validateFtsQuery(query: string): void {
  if (tokenizeQuery(query).length > MAX_FTS_QUERY_TERMS)
    throw new TypeError(`Full-text queries support at most ${String(MAX_FTS_QUERY_TERMS)} terms`);
}

/** Bitmask of query terms present in a token list: bit i set means terms[i] matched. */
export function termsMask(tokens: readonly string[], terms: readonly FtsQueryTerm[]): number {
  let mask = 0;
  for (const token of tokens) {
    for (let index = 0; index < terms.length; index += 1) {
      const term = terms[index];
      if (term !== undefined && (mask & (1 << index)) === 0 && termMatches(token, term)) {
        mask |= 1 << index;
      }
    }
  }
  return mask;
}

/** The all-terms-present mask; terms.length is capped at 32 so the shift stays in range. */
export function fullTermsMask(termCount: number): number {
  return termCount >= 32 ? -1 : (1 << termCount) - 1;
}

/**
 * Document-level MATCH truth over one row's rendered column values: every term must appear in
 * some column (AND across terms, OR across columns). All columns null → SQL unknown (null);
 * an empty query matches nothing.
 */
export function ftsMatchTruth(
  terms: readonly FtsQueryTerm[],
  values: Iterable<unknown>,
  render: (value: unknown) => string | undefined = renderDocumentValue,
): boolean | null {
  let anyPresent = false;
  let present: boolean[] | undefined;
  let satisfied = 0;
  for (const value of values) {
    if (value === null || value === undefined || typeof value === "boolean") continue;
    const rendered = render(value);
    if (rendered === undefined) continue;
    anyPresent = true;
    if (terms.length === 0 || satisfied === terms.length) continue;
    present ??= new Array<boolean>(terms.length).fill(false);
    for (const token of tokenize(rendered)) {
      for (let index = 0; index < terms.length; index += 1) {
        const term = terms[index];
        if (term !== undefined && present[index] !== true && termMatches(token, term)) {
          present[index] = true;
          satisfied += 1;
        }
      }
      if (satisfied === terms.length) break;
    }
  }
  if (!anyPresent) return null;
  return terms.length > 0 && satisfied === terms.length;
}

/**
 * Per-term frequencies of the query's terms in one token list, aligned with the term order.
 * A document matches when every slot is non-zero.
 */
export function termFrequencies(
  tokens: readonly string[],
  terms: readonly FtsQueryTerm[],
): number[] {
  const frequencies = new Array<number>(terms.length).fill(0);
  for (const token of tokens) {
    for (let index = 0; index < terms.length; index += 1) {
      const term = terms[index];
      if (term !== undefined && termMatches(token, term)) {
        frequencies[index] = (frequencies[index] ?? 0) + 1;
      }
    }
  }
  return frequencies;
}

/**
 * One term's BM25 contribution. Integer inputs only — see the module comment. `df` of zero
 * contributes nothing (the term appears in no document, so no row scores on it).
 */
export function bm25Score(
  tf: number,
  docLength: number,
  df: number,
  docCount: number,
  totalTokens: number,
): number {
  if (tf === 0 || df === 0 || docCount === 0) return 0;
  const idf = Math.log(1 + (docCount - df + 0.5) / (df + 0.5));
  const averageLength = totalTokens / docCount;
  const normalized =
    (tf * (BM25_K1 + 1)) /
    (tf +
      BM25_K1 * (1 - BM25_B + (BM25_B * docLength) / (averageLength === 0 ? 1 : averageLength)));
  return idf * normalized;
}

/** Sums the contributions of every query term for one document. */
export function bm25DocumentScore(
  frequencies: ArrayLike<number>,
  docLength: number,
  stats: FtsStats,
): number {
  let score = 0;
  for (let index = 0; index < frequencies.length; index += 1) {
    score += bm25Score(
      frequencies[index] ?? 0,
      docLength,
      stats.dfByTerm[index] ?? 0,
      stats.docCount,
      stats.totalTokens,
    );
  }
  return score;
}

/** Accumulates corpus statistics one document at a time; every producer feeds this. */
export class FtsStatsAccumulator {
  readonly #terms: readonly FtsQueryTerm[];
  readonly #stats: FtsStats;

  constructor(terms: readonly FtsQueryTerm[]) {
    this.#terms = terms;
    this.#stats = {
      docCount: 0,
      totalTokens: 0,
      dfByTerm: new Array<number>(terms.length).fill(0),
    };
  }

  /** Adds one document; an all-null row contributes a document of length 0. */
  addDocument(tokens: readonly string[]): void {
    this.#stats.docCount += 1;
    this.#stats.totalTokens += tokens.length;
    const frequencies = termFrequencies(tokens, this.#terms);
    for (let index = 0; index < frequencies.length; index += 1) {
      if ((frequencies[index] ?? 0) > 0) {
        this.#stats.dfByTerm[index] = (this.#stats.dfByTerm[index] ?? 0) + 1;
      }
    }
  }

  /** Adds one document from pre-aggregated counts (the dictionary-table producers). */
  addDocumentCounts(termMask: number, length: number): void {
    this.#stats.docCount += 1;
    this.#stats.totalTokens += length;
    for (let index = 0; index < this.#terms.length; index += 1) {
      if ((termMask & (1 << index)) !== 0) {
        this.#stats.dfByTerm[index] = (this.#stats.dfByTerm[index] ?? 0) + 1;
      }
    }
  }

  get stats(): FtsStats {
    return this.#stats;
  }
}

/**
 * Document-level BM25 for one row's rendered column values: term frequencies and document
 * length sum across columns (the document is the concatenation of its fields). All columns
 * null → SQL null; a document containing no query term scores 0.
 */
export function ftsBm25Row(
  terms: readonly FtsQueryTerm[],
  values: Iterable<unknown>,
  stats: FtsStats,
  render: (value: unknown) => string | undefined = renderDocumentValue,
): number | null {
  let anyPresent = false;
  let docLength = 0;
  let frequencies: number[] | undefined;
  for (const value of values) {
    if (value === null || value === undefined || typeof value === "boolean") continue;
    const rendered = render(value);
    if (rendered === undefined) continue;
    anyPresent = true;
    frequencies ??= new Array<number>(terms.length).fill(0);
    const tokens = tokenize(rendered);
    docLength += tokens.length;
    const partial = termFrequencies(tokens, terms);
    for (let index = 0; index < terms.length; index += 1) {
      frequencies[index] = (frequencies[index] ?? 0) + (partial[index] ?? 0);
    }
  }
  if (!anyPresent || frequencies === undefined) return null;
  return bm25DocumentScore(frequencies, docLength, stats);
}

/**
 * Renders a portable cell for the document. Logical-type adapters decode their representations
 * before entering this leaf. Booleans are excluded from documents.
 * Persisted postings store the terms of this text, so it stays the text they were built from:
 * a datetime's ISO 8601 form and the stored TIME and INTERVAL text, even though SQL text output
 * renders those as PostgreSQL does.
 */
export function renderDocumentValue(value: unknown): string | undefined {
  if (value === null || value === undefined || typeof value === "boolean") return undefined;
  if (value instanceof Date) return dateIsoString(value);
  if (typeof value === "number") return String(value);
  return typeof value === "string" ? value : undefined;
}
import { dateIsoString } from "../date-value.js";
