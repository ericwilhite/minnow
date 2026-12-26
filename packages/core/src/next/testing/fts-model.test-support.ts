/**
 * Independent FTS specification oracle over plain rows using `full-text/semantics.ts`
 * (the documented NFKC + lowercase + CJK bigram + BM25 k1=1.2 b=0.75 specification in
 * `apps/site/content/docs/sql/full-text-search.mdx`).
 */
import {
  FtsStatsAccumulator,
  ftsBm25Row,
  ftsMatchTruth,
  tokenize,
  tokenizeQuery,
  type FtsStats,
} from "../full-text.js";

export function ftsCorpusStats(
  documents: ReadonlyArray<ReadonlyArray<string | null | undefined>>,
  query: string,
): { readonly parsed: ReturnType<typeof tokenizeQuery>; readonly stats: FtsStats } {
  const parsed = tokenizeQuery(query);
  const acc = new FtsStatsAccumulator(parsed);
  for (const doc of documents) {
    const tokens: string[] = [];
    for (const member of doc) {
      if (typeof member === "string") {
        for (const token of tokenize(member)) tokens.push(token);
      }
    }
    acc.addDocument(tokens);
  }
  return { parsed, stats: acc.stats };
}

export function evalFtsMatch(
  doc: ReadonlyArray<string | null | undefined>,
  query: string,
): boolean | null {
  return ftsMatchTruth(tokenizeQuery(query), doc);
}

export function evalFtsBm25(
  documents: ReadonlyArray<ReadonlyArray<string | null | undefined>>,
  query: string,
): Array<number | null> {
  const { parsed, stats } = ftsCorpusStats(documents, query);
  return documents.map((doc) => ftsBm25Row(parsed, doc, stats));
}
