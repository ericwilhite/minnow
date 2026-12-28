/**
 * Generated: tabs of two builds of an app come and go, and pages that are left behind reload. Law
 * (engine/workers.mdx "A tab that is too old", `reloadTiming`): a page reloads at most four times
 * within a minute, whatever happens; and once an owner that it can use has the database, or nobody
 * has it, every page works again soon.
 */
import * as fc from "fast-check";
import { afterEach, expect, it } from "vitest";
import { createReach, SUPERSEDED_PAGE_STATES } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { sleep, until } from "../async.test-support.js";
import { loadTiming } from "../owner/connector.js";
import { ENGINE_VERSION } from "../owner/engine-version.js";
import { PROTOCOL_VERSION } from "../owner/protocol.js";
import { reloadTiming } from "../owner/superseded-page.js";
import { FullStorageWorld, type TabOptions } from "./full-storage.test-support.js";
import { NewerBuild, Page, laterBroker, silentBroker } from "./superseded-page.test-support.js";

/** All that waits for minutes runs this many times as fast. */
const SCALE = 100;
/** Time in which every page must work again once it can (the longest pause is 0.6 s here). */
const RECOVERS_MS = 10_000;

const production = { ...reloadTiming };
const triesMs = loadTiming.triesMs;
afterEach(() => {
  Object.assign(reloadTiming, production);
  loadTiming.triesMs = triesMs;
});

const BROKERS = {
  shared: {},
  none: { openBroker: null },
  silent: { openBroker: silentBroker, brokerTimeoutMs: 10 },
  later: { openBroker: laterBroker },
} satisfies Record<string, TabOptions>;
const BROKER_STATES: Partial<Record<keyof typeof BROKERS, string>> = {
  none: "no broker",
  silent: "a broker that never answers",
  later: "a broker of a later build",
};

const broker = fc.constantFrom("shared", "shared", "none", "silent", "later" as const);
const step = fc.oneof(
  {
    weight: 3,
    arbitrary: fc.record({ t: fc.constant("page" as const), broker, cached: fc.boolean() }),
  },
  {
    weight: 5,
    arbitrary: fc.record({ t: fc.constant("newer" as const), broker, unloaded: fc.boolean() }),
  },
  // The newer tabs close; another old one opens at once, or later.
  { weight: 3, arbitrary: fc.record({ t: fc.constant("leave" as const), taken: fc.boolean() }) },
  { weight: 1, arbitrary: fc.record({ t: fc.constant("away" as const), ms: fc.nat(500) }) },
  {
    weight: 1,
    arbitrary: fc.record({
      t: fc.constant("freeze" as const),
      page: fc.nat(),
      ms: fc.nat(500),
    }),
  },
);
const history = fc.record({
  skew: fc.constantFrom("protocol", "app" as const),
  first: fc.record({ broker, cached: fc.boolean() }),
  steps: fc.array(fc.tuple(step, fc.nat(250)), { minLength: 4, maxLength: 10 }),
});

/** What runs in a tab. */
interface Running {
  readonly status: string;
  close(): Promise<void>;
  /** Takes away the file of its owner worker, or puts it back. */
  unload(gone: boolean): void;
}

/** One tab of the browser: its page, and the build that it runs. */
interface OpenPage {
  readonly page: Page;
  readonly reloadedAt: number[];
  cached: boolean;
  newer: boolean;
  tab: Running;
}

it.each(seedsFor("next-owner-superseded-pages", [0x51de, 0x51df]))(
  "pages reload at most four times a minute, and work again once they can (seed %i)",
  async (seed) => {
    Object.assign(reloadTiming, {
      pausesMs: production.pausesMs.map((ms) => ms / SCALE),
      worksMs: production.worksMs / SCALE,
      staysMs: production.staysMs / SCALE,
      settlesMs: production.settlesMs / SCALE,
      askAgainMs: production.askAgainMs.map((ms) => ms / SCALE),
    });
    loadTiming.triesMs = triesMs / SCALE;
    const reach = createReach("next-owner-superseded-pages", SUPERSEDED_PAGE_STATES, {
      minimum: 2,
    });
    await fc.assert(
      fc.asyncProperty(history, async ({ skew, first, steps }) => {
        const entered = new Set<string>([
          skew === "app" ? "a later version of the app" : "no common protocol",
        ]);
        const world = new FullStorageWorld({ store: "OPFS", durability: "strict" });
        const pages: OpenPage[] = [];
        const newerTabs: Running[] = [];
        const closing: Array<Promise<unknown>> = [];
        const timers: Array<ReturnType<typeof setTimeout>> = [];
        let over = false;
        const close = (tab: Running) => {
          closing.push(tab.close().catch(() => undefined));
        };
        const client = (options: TabOptions): Running => {
          const tab = world.tab({ announcements: true, ...options });
          void tab.db.ready().catch(() => undefined);
          return {
            get status() {
              return tab.db.status;
            },
            close: () => tab.db.close(),
            unload: (gone) => {
              tab.unloaded = gone;
            },
          };
        };
        const open = (newer: boolean, page: Page | null, options: TabOptions, hosts = true) => {
          if (skew === "protocol" && newer && hosts) {
            const build = new NewerBuild(world);
            return { status: "ready", close: () => build.close(), unload: () => undefined };
          }
          const protocol = PROTOCOL_VERSION + 1;
          const tab = client({
            lifecycleTarget: page?.target ?? null,
            ...options,
            ...(skew === "app"
              ? { appVersion: newer ? 2 : 1, minAppVersion: newer ? 2 : 0 }
              : newer
                ? {
                    protocolOptions: {
                      engine: ENGINE_VERSION + 1,
                      protocol,
                      minProtocol: protocol,
                    },
                  }
                : {}),
          });
          tab.unload(!hosts);
          return tab;
        };
        const openPage = (options: TabOptions, cached: boolean) => {
          const page = new Page(world);
          const reloadedAt: number[] = [];
          const opened: OpenPage = {
            page,
            reloadedAt,
            cached,
            newer: false,
            tab: open(false, page, options),
          };
          const { reload } = page.location;
          page.location.reload = () => {
            reloadedAt.push(Date.now());
            if (reloadedAt.length > 1) entered.add("one page reloads again");
            reload();
          };
          page.onreload = () => {
            if (over) return;
            close(opened.tab);
            opened.newer ||= !opened.cached;
            entered.add(
              opened.newer
                ? "a page that reloads into the newer build"
                : "a page whose cache keeps the old build",
            );
            opened.tab = open(opened.newer, page, options);
          };
          pages.push(opened);
        };
        const away = (gone: boolean) => {
          for (const { page, tab } of pages) {
            page.server = gone ? null : { status: 200 };
            tab.unload(gone);
          }
        };
        const life = (page: Page, event: string) => page.document.dispatchEvent(new Event(event));
        const works = (which: readonly OpenPage[], what: string) =>
          until(() => which.every(({ tab }) => tab.status === "ready"), RECOVERS_MS).catch(() => {
            const states = which.map(
              ({ tab, reloadedAt, newer }) =>
                `${newer ? "newer" : "old"} ${tab.status}, ${String(reloadedAt.length)} reloads`,
            );
            throw new Error(`${what}: ${states.join("; ")}`);
          });
        const run = (next: (typeof steps)[number][0]) => {
          if ("broker" in next) {
            const state = BROKER_STATES[next.broker];
            if (state !== undefined) entered.add(state);
          }
          switch (next.t) {
            case "page":
              if (pages.length < 4) openPage(BROKERS[next.broker], next.cached);
              return;
            case "newer": {
              if (next.unloaded) entered.add("a newer tab that cannot host");
              newerTabs.push(open(true, null, BROKERS[next.broker], !next.unloaded));
              return;
            }
            case "leave":
              if (next.taken && newerTabs.length > 0 && pages.length < 5) {
                openPage({}, true);
                entered.add("another old tab takes the database");
              }
              for (const tab of newerTabs.splice(0)) close(tab);
              return;
            case "away":
              entered.add("the server is away");
              away(true);
              timers.push(
                setTimeout(() => {
                  away(false);
                }, next.ms),
              );
              return;
            case "freeze": {
              const page = pages[next.page % pages.length]?.page;
              if (page === undefined) return;
              entered.add("a frozen page");
              life(page, "freeze");
              timers.push(
                setTimeout(() => {
                  life(page, "resume");
                }, next.ms),
              );
            }
          }
        };
        try {
          run({ t: "page", ...first });
          for (const [next, ms] of steps) {
            run(next);
            await sleep(ms);
          }
          for (const timer of timers.splice(0)) clearTimeout(timer);
          away(false);
          for (const { page } of pages) life(page, "resume");
          await works(
            pages.filter(({ newer }) => newer),
            "a page of the newer build",
          );
          // Every newer tab goes, and the server has the old build again.
          for (const opened of pages) opened.cached = true;
          for (const { tab } of pages.filter(({ newer }) => newer)) close(tab);
          for (const tab of newerTabs.splice(0)) close(tab);
          await works(
            pages.filter(({ newer }) => !newer),
            "nobody but the old build is left",
          );
          for (const { reloadedAt } of pages)
            for (const at of reloadedAt) {
              const minute = reloadedAt.filter(
                (other) => other >= at && other < at + reloadTiming.worksMs,
              );
              expect(minute.length, `reloads at ${reloadedAt.join(", ")}`).toBeLessThanOrEqual(4);
            }
        } finally {
          over = true;
          for (const timer of timers) clearTimeout(timer);
          for (const { tab } of pages) close(tab);
          for (const tab of newerTabs) close(tab);
          await Promise.all(closing);
        }
        reach.recordHistory(entered);
      }),
      { seed, numRuns: 12, endOnFailure: true },
    );
    reach.assertReached();
  },
  240_000,
);
