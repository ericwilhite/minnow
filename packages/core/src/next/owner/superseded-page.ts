/**
 * What a page does once a newer build has the database and this one cannot follow
 * (`whenSuperseded`): it reloads, which loads the newer build, and does so at most once a minute.
 * A server or a cache that still hands out the old page must not make it reload for ever.
 */

/** The slice of `window` this needs. */
export interface SupersededPage {
  readonly location: { reload(): void };
  readonly sessionStorage: Pick<Storage, "getItem" | "setItem">;
}

/** A page superseded again this soon after a reload stays, and says so (`SupersededError`). */
const RELOAD_INTERVAL_MS = 60_000;

/** A page still there this long after its reload counts as staying. Shorter in tests. */
export const reloadTiming = { staysMs: 5_000 };

/** Read by later builds too, so it keeps this name and meaning: when the page reloaded last. */
export const reloadNoteName = (database: string): string => `minnow:superseded-reload:${database}`;

/**
 * Whether the page may reload now, and if so notes that it does. Nothing but the minute clears the
 * note: a build that is superseded again after a good start would otherwise reload each time. A
 * page that cannot keep a note does not reload.
 */
export function claimReload(page: SupersededPage, database: string, now = Date.now()): boolean {
  try {
    const name = reloadNoteName(database);
    const last = Number(page.sessionStorage.getItem(name) ?? Number.NaN);
    if (Math.abs(now - last) < RELOAD_INTERVAL_MS) return false;
    page.sessionStorage.setItem(name, String(now));
    return page.sessionStorage.getItem(name) === String(now);
  } catch {
    return false;
  }
}
