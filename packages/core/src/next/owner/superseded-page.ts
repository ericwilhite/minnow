/**
 * What a page does once a newer build has the database and this one cannot follow
 * (`whenSuperseded`): it reloads, which loads the newer build, and does so at most once a minute.
 * A server or a cache that still hands out the old page must not make it reload for ever: a page
 * superseded again right after a reload tries once more when the minute is over. It also tries
 * whenever the newer build has let go of the database, since this build may have it again then.
 */
import type { WebLockManager } from "../web-locks.js";
import { hostLockName } from "./election.js";
import type { SupersededError } from "./errors.js";
import { watchLock } from "./web-locks.js";

/** The slice of `window` this needs. */
export interface SupersededPage extends Pick<EventTarget, "addEventListener"> {
  readonly location: { reload(): void };
  readonly sessionStorage: Pick<Storage, "getItem" | "setItem">;
  readonly navigator?: {
    readonly onLine: boolean;
    readonly serviceWorker?: { readonly controller: unknown };
  };
}

/**
 * `intervalMs`: a page reloads at most once in it. `staysMs`: a page still there this long after
 * its reload counts as staying. `settlesMs`: a database without an owner for this long has none: a
 * further tab of the newer build would host it by then. Shorter in tests.
 */
export const reloadTiming = { intervalMs: 60_000, staysMs: 5_000, settlesMs: 1_000 };

/**
 * The note a page leaves for the next load, in `sessionStorage`. Later builds read and write it
 * too, so its name and value keep their form: when the page reloaded last (`Date.now()`), and
 * after a space, `again` if that was its second reload in a row.
 */
export const reloadNoteName = (database: string): string => `minnow:superseded-reload:${database}`;

/** The reload before this load of the page: how long ago, and whether it was the second in a row. */
function lastReload(page: SupersededPage, database: string, now: number) {
  const [at, again] = (page.sessionStorage.getItem(reloadNoteName(database)) ?? "").split(" ");
  // A clock that was set back does not end reloads for longer than the interval.
  return { ago: at ? Math.abs(now - Number(at)) : Infinity, again: again !== undefined };
}

/** Notes that the page reloads now. False if it cannot keep a note: then it must not reload. */
function noteReload(page: SupersededPage, database: string, again: boolean): boolean {
  const note = String(Date.now()) + (again ? " again" : "");
  page.sessionStorage.setItem(reloadNoteName(database), note);
  return page.sessionStorage.getItem(reloadNoteName(database)) === note;
}

/**
 * Reloads a superseded page as far as the note allows, and tells the app (`tell`) each time it
 * changes whether the page reloads by itself. An owner that this page hosted has let go of the
 * storage by then: it says that it leaves only after that. Returns whether the page reloads now,
 * and what stops it.
 */
export function supersedePage(options: {
  readonly page: SupersededPage;
  readonly database: string;
  readonly locks: WebLockManager;
  readonly error: SupersededError;
  readonly tell: (reloading: boolean) => void;
}): { readonly reloading: boolean; stop(): void } {
  const { page, database } = options;
  let stopped = false;
  let unwatch: (() => void) | null = null;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let settling: ReturnType<typeof setTimeout> | undefined;
  const stopWaiting = () => {
    clearTimeout(timer);
    clearTimeout(settling);
    unwatch?.();
  };
  const reload = (again: boolean): void => {
    const go = () => {
      if (stopped) return;
      noteReload(page, database, again);
      page.location.reload();
      // The page may stay: its `beforeunload` handler can let the user keep it.
      timer = setTimeout(() => {
        options.tell(false);
      }, reloadTiming.staysMs);
    };
    const { navigator } = page;
    // Offline, a reload ends on the browser's error page, unless a service worker answers it.
    if (navigator?.onLine === false && !navigator.serviceWorker?.controller)
      page.addEventListener("online", go, { once: true });
    else go();
  };
  /** A reload after the first one that this load of the page could not make at once. */
  const reloadLater = (again: boolean) => {
    stopWaiting();
    if (stopped || !noteReload(page, database, again)) return;
    options.tell(true);
    reload(again);
  };
  const whenFree = (then: () => void): void => {
    const watch = watchLock(options.locks, hostLockName(database));
    unwatch = watch.stop;
    watch.gone.addEventListener("abort", () => {
      settling = setTimeout(() => {
        void (options.locks.query?.() ?? Promise.resolve({ held: [] })).then(({ held }) => {
          if (stopped) return;
          if (held?.some(({ name }) => name === hostLockName(database))) whenFree(then);
          else then();
        });
      }, reloadTiming.settlesMs);
    });
  };
  let reloading = false;
  try {
    const { ago, again } = lastReload(page, database, Date.now());
    if (!(ago < reloadTiming.intervalMs)) {
      reloading = noteReload(page, database, false);
      if (reloading) reload(false);
    } else {
      if (!again)
        timer = setTimeout(() => {
          reloadLater(true);
        }, reloadTiming.intervalMs - ago);
      // Nobody else holds the database in the other cases: there is nothing to wait for.
      if (options.error.reason === "protocol" || options.error.reason === "appVersion")
        whenFree(() => {
          reloadLater(again);
        });
    }
  } catch {
    // No `sessionStorage`: it keeps no note, so it does not reload.
  }
  return {
    reloading,
    stop: () => {
      stopped = true;
      stopWaiting();
    },
  };
}
