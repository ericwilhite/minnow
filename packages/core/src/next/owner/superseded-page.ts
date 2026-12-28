/**
 * What a page does once a newer build has the database and this one cannot follow
 * (`whenSuperseded`): it reloads, which loads the newer build.
 *
 * A server or a cache may still hand out the old page, so every reload passes one limiter that
 * outlives the page (`reloadNoteName`): the first is made at once, each further one after a longer
 * pause (`reloadTiming.pausesMs`), and a page that worked with an owner for `worksMs` starts from
 * the beginning. Superseded again after a reload, a page reloads:
 * - after a minute, and then ever less often (`reloadTiming.stillMs`), as the server or the cache
 *   may have the new build by then;
 * - whenever this build can use the database again: nobody has it any more, or an owner has it that
 *   accepts this build.
 *
 * It reloads only while its address answers: the browser's error page is worse than an old page.
 */
import type { WebLockManager } from "../web-locks.js";
import { nextTask } from "./client.js";
import {
  compareProtocolRanges,
  hostLockName,
  openChannel,
  skewChannelName,
  type LifecycleEvent,
  type SkewSignal,
} from "./election.js";
import type { SupersededError } from "./errors.js";
import { watchLock } from "./web-locks.js";

/** The slice of `window` this needs. */
export interface SupersededPage extends Pick<
  EventTarget,
  "addEventListener" | "removeEventListener"
> {
  readonly document: Pick<EventTarget, "addEventListener" | "removeEventListener">;
  readonly location: { readonly href: string; reload(): void };
  readonly sessionStorage: Pick<Storage, "getItem" | "setItem">;
  readonly navigator?: { readonly serviceWorker?: { readonly controller: unknown } };
  fetch(url: string, init: RequestInit): Promise<Pick<Response, "status" | "type" | "body">>;
}

/**
 * `pausesMs`: the least time between two reloads, by how many were made; the last one for all
 * further. `stillMs`: the pause before the next one while this build still cannot use the database,
 * by how many were made: 1, 5 and 15 minutes after the first, then every hour. `worksMs`: a page connected this long has got what it reloaded for. `staysMs`: a page
 * still there this long after its reload counts as staying. `settlesMs`: a database without an
 * owner for this long has none: a further tab of the newer build would host it by then.
 * `answerMs`: how long the page's address has to answer. `askAgainMs`: the first and the longest
 * pause before an address that did not is asked again. Shorter in tests.
 */
export const reloadTiming = {
  pausesMs: [0, 1_000, 5_000, 30_000, 60_000],
  stillMs: [60_000, 240_000, 600_000, 3_600_000],
  worksMs: 60_000,
  staysMs: 5_000,
  settlesMs: 1_000,
  answerMs: 10_000,
  askAgainMs: [1_000, 30_000],
};

/**
 * The note a page leaves for its next load, in `sessionStorage`. Builds of all versions read and
 * write it, so its name, `at` and `count` keep their meaning: when the page reloaded last
 * (`Date.now()`), and how many reloads it made since it last worked. A later build may add fields,
 * which the others ignore, and raises `v` then.
 */
export const reloadNoteName = (database: string): string => `minnow:superseded-reload:${database}`;

const NOTE_VERSION = 1;

const longestPause = (): number => reloadTiming.pausesMs.at(-1) ?? 0;

/** What a page's reloads depend on. */
export interface PageReloadsOptions {
  readonly page: SupersededPage;
  readonly database: string;
  readonly locks: WebLockManager;
  readonly client: {
    readonly protocol: number;
    readonly minProtocol: number;
    readonly appVersion: number;
  };
  /** Resolves once an owner that this page hosted has let go of the database. */
  readonly released: () => Promise<unknown>;
  /** Told each time it changes whether the page reloads by itself. */
  readonly tell: (reloading: boolean) => void;
}

export class PageReloads {
  readonly #options: PageReloadsOptions;
  #worksTimer: ReturnType<typeof setTimeout> | undefined;
  #timers: Array<ReturnType<typeof setTimeout>> = [];
  #watch: ReturnType<typeof watchLock> | null = null;
  #channel: BroadcastChannel | null = null;
  /** Raised when what runs must not go on: the page was frozen, or its client closed. */
  #epoch = 0;
  /** `waiting`: superseded, for this build to be of use. `leaving`: for the address to answer. */
  #state: "working" | "waiting" | "leaving" | "ended" = "working";
  /** This build could not use the database for who has it, not for what is stored or missing. */
  #kept = false;
  /** Somebody had it, so its being free is news. */
  #taken = false;
  #freeSince: number | null = null;
  /** A timer waits for the limiter. */
  #pausing = false;
  /** The app was told that the page stays. */
  #saidStays = false;

  constructor(options: PageReloadsOptions) {
    this.#options = options;
  }

  /** The page has an owner, or has none any more. */
  connected(connected: boolean): void {
    clearTimeout(this.#worksTimer);
    if (!connected || this.#state !== "working") return;
    this.#worksTimer = setTimeout(() => {
      const { at, count } = this.#read();
      if (count > 0) this.#write(at, 0);
    }, reloadTiming.worksMs);
  }

  /** The page is superseded. Returns whether it reloads now. */
  supersede({ reason, cause }: SupersededError): boolean {
    clearTimeout(this.#worksTimer);
    const { at, count, ago } = this.#read();
    // Without a note that lasts it must not reload.
    if (!this.#write(at, count)) return false;
    this.#kept = reason === "protocol" || reason === "appVersion";
    // With a cause it met no other build: it only found no owner that it can use.
    this.#taken = this.#kept && cause === undefined;
    if (count === 0 || ago >= longestPause()) {
      this.#leave();
      return true;
    }
    this.#state = "waiting";
    this.#saidStays = true;
    this.#wait();
    return false;
  }

  /** A frozen page keeps no lock request and no timer: it looks again when it is back. */
  lifecycle(event: LifecycleEvent): void {
    if (event === "freeze" || event === "pagehide") this.#stop();
    else if (event === "resume" || event === "pageshow") {
      this.#stop();
      if (this.#state === "waiting") this.#wait();
      else if (this.#state === "leaving") this.#leave();
    }
  }

  close(): void {
    this.#state = "ended";
    clearTimeout(this.#worksTimer);
    this.#stop();
  }

  #stop(): void {
    this.#epoch++;
    for (const timer of this.#timers.splice(0)) clearTimeout(timer);
    this.#watch?.stop();
    this.#watch = null;
    this.#channel?.close();
    this.#channel = null;
    this.#freeSince = null;
    this.#pausing = false;
  }

  #after(ms: number, then: () => void): void {
    this.#timers.push(setTimeout(then, Math.max(0, ms)));
  }

  // ---- the limiter ----

  #read(): { readonly at: number; readonly count: number; readonly ago: number } {
    const { page, database } = this.#options;
    let at = 0;
    let count = 0;
    try {
      const text = page.sessionStorage.getItem(reloadNoteName(database));
      if (text !== null) {
        const note = JSON.parse(text) as { readonly at: unknown; readonly count: unknown };
        // One that nobody can read counts as a reload just now.
        at = Number.isFinite(note.at) ? (note.at as number) : Date.now();
        count = Number.isSafeInteger(note.count) ? (note.count as number) : 1;
      }
    } catch {
      [at, count] = [Date.now(), 1];
    }
    // A clock that was set back does not end reloads for longer than a pause.
    return {
      at,
      count: Math.min(Math.max(count, 0), reloadTiming.pausesMs.length),
      ago: Math.abs(Date.now() - at),
    };
  }

  /** False if the page cannot keep a note. */
  #write(at: number, count: number): boolean {
    const { page, database } = this.#options;
    const note = JSON.stringify({ v: NOTE_VERSION, at, count });
    try {
      page.sessionStorage.setItem(reloadNoteName(database), note);
      return page.sessionStorage.getItem(reloadNoteName(database)) === note;
    } catch {
      return false;
    }
  }

  // ---- waiting ----

  #wait(): void {
    const { count, ago } = this.#read();
    const { stillMs } = reloadTiming;
    this.#after((stillMs[count - 1] ?? stillMs.at(-1) ?? 0) - ago, () => {
      this.#leave();
    });
    const epoch = this.#epoch;
    void this.#options.released().then(() => {
      if (epoch === this.#epoch) void this.#look();
    });
  }

  /** Looks who has the database, and again whenever that changes. */
  async #look(): Promise<void> {
    const { database, locks, client } = this.#options;
    const epoch = this.#epoch;
    const { held } = (await locks.query?.().catch(() => undefined)) ?? {};
    if (epoch !== this.#epoch) return;
    if (this.#channel === null) {
      this.#channel = openChannel(skewChannelName(database));
      if (this.#channel !== null)
        this.#channel.onmessage = ({ data }: MessageEvent<SkewSignal | null>) => {
          if (
            data?.t === "owner" &&
            client.appVersion >= (data.minAppVersion ?? 0) &&
            compareProtocolRanges(
              { min: client.minProtocol, max: client.protocol },
              { min: data.minProtocol ?? data.protocol, max: data.protocol },
            ) === "compatible"
          )
            this.#usable();
        };
    }
    if (held?.some(({ name }) => name === hostLockName(database))) {
      this.#freeSince = null;
      this.#taken = this.#kept;
      this.#watch?.stop();
      const watch = watchLock(locks, hostLockName(database));
      this.#watch = watch;
      watch.gone.addEventListener("abort", () => {
        if (this.#watch === watch) void this.#look();
      });
      this.#channel?.postMessage({
        t: "whoOwns",
        protocol: client.protocol,
        broker: null,
      } satisfies SkewSignal);
      return;
    }
    if (!this.#taken) return;
    this.#freeSince ??= performance.now();
    const settles = this.#freeSince + reloadTiming.settlesMs - performance.now();
    if (settles > 0) this.#after(settles, () => void this.#look());
    else this.#usable();
  }

  /** This build can use the database now: the page reloads as soon as the limiter lets it. */
  #usable(): void {
    if (this.#state !== "waiting" || this.#pausing) return;
    const { count, ago } = this.#read();
    const pause = (reloadTiming.pausesMs[count] ?? longestPause()) - ago;
    if (pause <= 0) {
      this.#leave();
      return;
    }
    this.#pausing = true;
    this.#after(pause, () => {
      this.#pausing = false;
      void this.#look();
    });
  }

  // ---- reloading ----

  #leave(): void {
    this.#stop();
    this.#state = "leaving";
    void this.#reload();
  }

  async #reload(): Promise<void> {
    const { page } = this.#options;
    const epoch = this.#epoch;
    const [first = 0, longest = 0] = reloadTiming.askAgainMs;
    let pause = first;
    // A service worker that controls the page answers the reload, also offline.
    while (!page.navigator?.serviceWorker?.controller && !(await this.#answers())) {
      if (epoch !== this.#epoch) return;
      await new Promise<void>((resolve) => {
        const again = () => {
          page.removeEventListener("online", again);
          resolve();
        };
        page.addEventListener("online", again);
        this.#after(pause, again);
      });
      if (epoch !== this.#epoch) return;
      pause = Math.min(2 * pause, longest);
    }
    if (epoch !== this.#epoch) return;
    if (this.#write(Date.now(), this.#read().count + 1)) {
      if (this.#saidStays) this.#options.tell(true);
      page.location.reload();
    }
    // The page may stay: its `beforeunload` handler can let the user keep it.
    this.#after(reloadTiming.staysMs, () => {
      this.#state = "ended";
      this.#options.tell(false);
    });
  }

  /** Whether the server answers for the page's address. An error of the server is no answer. */
  async #answers(): Promise<boolean> {
    const { page } = this.#options;
    let blocked = false;
    const bound = new AbortController();
    const timer = setTimeout(() => {
      bound.abort();
    }, reloadTiming.answerMs);
    const violated = (event: Event) => {
      blocked ||= (event as SecurityPolicyViolationEvent).effectiveDirective === "connect-src";
    };
    page.document.addEventListener("securitypolicyviolation", violated);
    try {
      const { status, type, body } = await page.fetch(page.location.href, {
        cache: "no-store",
        redirect: "manual",
        signal: bound.signal,
      });
      void body?.cancel().catch(() => undefined);
      return type === "opaqueredirect" || status < 500;
    } catch {
      await nextTask();
      // The page's policy forbids the question: then nothing is known against a reload.
      return blocked;
    } finally {
      clearTimeout(timer);
      page.document.removeEventListener("securitypolicyviolation", violated);
    }
  }
}
