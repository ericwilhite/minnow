/**
 * MATCH and BM25 over plain rows, written from docs/sql/full-text-search.mdx: NFKC, lowercase,
 * runs of letters and digits, character pairs for Chinese and Japanese, terms joined by AND, a
 * trailing `*` for a prefix, the first 4,096 words of a value and the first 32 characters of a word,
 * and BM25 (k1 = 1.2, b = 0.75) over the whole corpus. It calls none of the engine's full-text
 * functions, so an engine defect cannot hide in it.
 */
type Document = ReadonlyArray<string | null | undefined>;

const CJK_RUN = /([\p{scx=Han}\p{scx=Hiragana}\p{scx=Katakana}]+)/u;

function words(text: string): string[] {
  const runs =
    text
      .normalize("NFKC")
      .toLowerCase()
      .match(/[\p{L}\p{N}]+/gu) ?? [];
  // Splitting on one group puts the Chinese and Japanese parts at the odd places.
  const parts = runs.flatMap((run) =>
    run.split(CJK_RUN).flatMap((part, at) => {
      const characters = Array.from(part);
      if (at % 2 === 0 || characters.length === 1) return part === "" ? [] : [part];
      return characters.slice(1).map((second, first) => `${characters[first] ?? ""}${second}`);
    }),
  );
  return parts.slice(0, 4096).map((word) => word.slice(0, 32));
}

/** One test per query term: whether a word of a document counts for it. */
function matchers(query: string): Array<(word: string) => boolean> {
  return query.split(/\s+/u).flatMap((chunk) => {
    const terms = words(chunk);
    return terms.map((term, at) =>
      chunk.endsWith("*") && at === terms.length - 1
        ? (word: string) => word.startsWith(term)
        : (word: string) => word === term,
    );
  });
}

/** The words of a row's columns, or null when every column is NULL. */
function documentWords(document: Document): string[] | null {
  const texts = document.filter((text) => typeof text === "string");
  return texts.length === 0 ? null : texts.flatMap(words);
}

export function evalFtsMatch(document: Document, query: string): boolean | null {
  const found = documentWords(document);
  if (found === null) return null;
  const terms = matchers(query);
  return terms.length > 0 && terms.every((matches) => found.some(matches));
}

export function evalFtsBm25(documents: readonly Document[], query: string): Array<number | null> {
  const terms = matchers(query);
  const corpus = documents.map(documentWords);
  const total = corpus.reduce((sum, found) => sum + (found?.length ?? 0), 0);
  const average = total === 0 ? 1 : total / corpus.length;
  const holders = terms.map((matches) => corpus.filter((found) => found?.some(matches)).length);
  return corpus.map((found) => {
    if (found === null) return null;
    let score = 0;
    for (const [at, matches] of terms.entries()) {
      const count = found.filter(matches).length;
      const n = holders[at] ?? 0;
      if (count === 0) continue;
      const rarity = Math.log(1 + (corpus.length - n + 0.5) / (n + 0.5));
      score +=
        rarity *
        ((count * (1.2 + 1)) / (count + 1.2 * (1 - 0.75 + (0.75 * found.length) / average)));
    }
    return score;
  });
}
