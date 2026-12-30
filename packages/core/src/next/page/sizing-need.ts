/**
 * What source sizing (read-bounds.ts) must read of a page to bound it: usually nothing. A page
 * read here costs a cold query a platform read before it starts, so sizing asks this first and
 * reads what is left in groups (read-ahead.ts).
 */
import type { PageEntry } from "../format/manifest.js";
import { PageEncoding } from "../format/manifest.js";

/** What sizing must read of a page to bound it. */
export const PageNeed = {
  /** Nothing: the directory entry already gives every term. */
  none: 0,
  /** The stored bytes: a gzip page's raw length is their first word. Nothing is inflated. */
  length: 1,
  /** The parsed page: its values' own lengths. */
  values: 2,
} as const;
export type PageNeed = (typeof PageNeed)[keyof typeof PageNeed];

export interface PageQuestion {
  /** The exact longest value of a varlen column is wanted, not a bound from its page. */
  readonly longestValue: boolean;
  /** Out-of-line values are wanted row by row (a one-row read), not summed over a window. */
  readonly rowValues: boolean;
  /** The rows sized, and the rows of one scan window. */
  readonly rows: number;
  readonly span: number;
}

export const isGzipPage = (entry: PageEntry): boolean => (entry.encoding & PageEncoding.gzip) !== 0;
/** Encodings are values, not flags: only `gzip` may be tested with a mask. */
export const isDictionaryPage = (entry: PageEntry): boolean =>
  (entry.encoding & ~PageEncoding.gzip) === PageEncoding.dictionary;

export function pageNeed(page: PageEntry, ask: PageQuestion): PageNeed {
  if (page.largeRegion != null) {
    // The region is tiled exactly by the page's out-of-line values (checked when the page is
    // parsed), so a page wholly inside one window needs no pointer to sum them.
    const end = page.firstRow + page.rowCount;
    const whole =
      end <= ask.rows && Math.floor(page.firstRow / ask.span) === Math.floor((end - 1) / ask.span);
    if (ask.rowValues || !whole) return PageNeed.values;
  } else if (
    ask.longestValue &&
    // A dictionary page's values are the dictionary's, measured once for the chunk.
    !isDictionaryPage(page) &&
    page.nullCount < page.rowCount
  )
    return PageNeed.values;
  return isGzipPage(page) ? PageNeed.length : PageNeed.none;
}
