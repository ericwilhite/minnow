import { MAX_CACHEABLE_TEXT_CHARACTERS } from "./cache-limits.js";
import { MAX_FTS_QUERY_TERMS } from "../full-text/limits.js";
import { tokenizeQuery, type FtsQueryTerm } from "../full-text/semantics.js";

const queryTermsCache = new Map<string, FtsQueryTerm[]>();

/** Tokenized query terms with a bounded compilation cache. */
function cachedQueryTerms(query: string): FtsQueryTerm[] {
  const cached = queryTermsCache.get(query);
  if (cached !== undefined) return cached;
  const terms = tokenizeQuery(query);
  if (query.length > MAX_CACHEABLE_TEXT_CHARACTERS) return terms;
  if (queryTermsCache.size >= 128) queryTermsCache.clear();
  queryTermsCache.set(query, terms);
  return terms;
}

/** Compile-time validation shared by the SQL parser. */
export function validateFtsQuery(query: string): void {
  if (cachedQueryTerms(query).length > MAX_FTS_QUERY_TERMS) {
    throw new TypeError(`Full-text queries support at most ${String(MAX_FTS_QUERY_TERMS)} terms`);
  }
}
