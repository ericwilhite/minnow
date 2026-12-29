/** The app of the upgrade suites (upgrade-tabs*.spec.ts) in one browser profile, and its checks. */
import { expect, test, type BrowserContext, type Page } from "@playwright/test";
import type { Report, TabConfig, TabHandle } from "../browser/upgrade-tabs/page.js";
import { requireWorkerOpfs } from "./fixtures.js";
import { Site, type Build } from "./upgrade-tabs-site.js";

export type TabWindow = Window & { minnowTab?: TabHandle };

/** `SupersededError` of 0.20.1 has no `effect`: its call was never sent, or never committed. */
const promisesNothingStored = ({ name, effect }: Report): boolean =>
  effect === "none" || name === "SupersededError";

/** One app in one browser profile: its tabs, its deploys, and what they reported. */
export class App {
  readonly #pages = new Map<string, Page>();
  /** When each tab was opened, with which build, and when it was closed. */
  readonly #tabs = new Map<string, { build: string; opened: number; closed: number }>();

  private constructor(
    readonly context: BrowserContext,
    readonly site: Site,
    readonly store: TabConfig["store"],
  ) {}

  static async start(
    context: BrowserContext,
    store: TabConfig["store"],
    first: Build,
  ): Promise<App> {
    const app = new App(context, await Site.start(first), store);
    const probe = await context.newPage();
    await probe.goto(app.site.origin);
    if (store === "opfs") await requireWorkerOpfs(probe);
    await probe.close();
    app.site.reports.length = 0;
    return app;
  }

  async open(tab: string, config: Partial<TabConfig> = {}): Promise<Page> {
    const page = await this.context.newPage();
    this.#pages.set(tab, page);
    const full: TabConfig = { store: this.store, db: "app", ...config };
    const query = new URLSearchParams({ tab, config: JSON.stringify(full) });
    this.#tabs.set(tab, { build: this.site.serves(tab).id, opened: Date.now(), closed: Infinity });
    await page.goto(`${this.site.origin}/?${query.toString()}`, { waitUntil: "commit" });
    return page;
  }

  async close(tab: string): Promise<void> {
    const page = this.#pages.get(tab);
    this.#pages.delete(tab);
    const times = this.#tabs.get(tab);
    if (times !== undefined) times.closed = Date.now();
    await page?.close();
  }

  /** Waits until `tab` was answered by `build`, and returns how long its load took to get there. */
  async answers(tab: string, build: Build, timeout = 10_000): Promise<number> {
    await expect
      .poll(() => this.site.of(tab, "answer", build.id).length, {
        timeout,
        message: `${tab} is answered by ${build.id}`,
      })
      .toBeGreaterThan(0);
    const answer = this.site.of(tab, "answer", build.id)[0];
    const load = this.site.of(tab, "load", build.id).find(({ load }) => load === answer?.load);
    return (answer?.t ?? 0) - (load?.t ?? 0);
  }

  /** Waits until each of `tabs` was answered later than `time`. */
  async answersAfter(tabs: readonly string[], time: number, timeout = 10_000): Promise<void> {
    for (const tab of tabs)
      await expect
        .poll(() => this.site.of(tab, "answer").some(({ t }) => t > time), {
          timeout,
          message: `${tab} is still answered`,
        })
        .toBe(true);
  }

  /**
   * For each tab of another build that opened beside older ones: how long after its opening each
   * of those worked again, which is when the longest pause between its answers ended. Less than
   * 250 ms without an answer is no pause.
   */
  takeovers(): string[] {
    const found: string[] = [];
    for (const [tab, { build, opened, closed }] of this.#tabs)
      for (const [older, times] of this.#tabs) {
        if (times.opened >= opened || times.build === build) continue;
        const end = Math.min(closed, times.closed);
        const answers = this.site.of(older, "answer").filter(({ t }) => t < end);
        if ((answers[0]?.t ?? Infinity) > opened) continue;
        let [longest, back] = [0, 0];
        answers.forEach(({ t }, i) => {
          const pause = t - (answers[i - 1]?.t ?? t);
          if (t > opened && pause > longest) [longest, back] = [pause, t - opened];
        });
        const last = answers.at(-1)?.t ?? 0;
        const refused = this.site.of(older, "error").some(({ t }) => t > last && t < end);
        found.push(
          `${older} beside ${tab}: ${refused ? "refused" : longest < 250 ? "no pause" : `${String(Math.round(back))} ms`}`,
        );
      }
    return found;
  }

  /** How often a page started the worker file of `build`. */
  starts({ worker }: Build): number {
    return this.site.reports.filter(({ kind, url }) => kind === "start" && url === worker).length;
  }

  /** Builds whose owner worker was fetched, in order: who hosted the database. */
  hosts(): string[] {
    return this.site.workers.map(({ id }) => id);
  }

  reloads(tab: string): number {
    return this.site.of(tab, "load").length - 1;
  }

  /** The time between two reloads of `tab`, in ms, for each reload after its first. */
  reloadPauses(tab: string): number[] {
    const loads = this.site.of(tab, "load").slice(1);
    return loads.slice(1).map(({ t }, i) => Math.round(t - (loads[i]?.t ?? 0)));
  }

  /**
   * How busy the main thread of `tab` is over `ms`: the longest time a 20 ms timer was late, and in
   * Chromium the share of the time that the page ran something. The page must not reload meanwhile.
   */
  async busy(tab: string, ms: number): Promise<{ late: number; share: number }> {
    const page = this.#pages.get(tab);
    if (page === undefined) throw new Error(`no tab ${tab}`);
    const chromium = this.context.browser()?.browserType().name() === "chromium";
    const session = chromium ? await this.context.newCDPSession(page) : null;
    await session?.send("Performance.enable");
    const ran = async () => {
      const metrics = (await session?.send("Performance.getMetrics"))?.metrics ?? [];
      return metrics.find(({ name }) => name === "TaskDuration")?.value ?? 0;
    };
    const before = await ran();
    const late = await page.evaluate(
      (span) =>
        new Promise<number>((resolve) => {
          let [last, longest] = [performance.now(), 0];
          const timer = setInterval(() => {
            const now = performance.now();
            [last, longest] = [now, Math.max(longest, now - last - 20)];
          }, 20);
          setTimeout(() => {
            clearInterval(timer);
            resolve(longest);
          }, span);
        }),
      ms,
    );
    const share = ((await ran()) - before) / (ms / 1_000);
    await session?.detach();
    test.info().annotations.push({
      type: "main thread",
      description: `${tab}: ${String(Math.round(late))} ms late, ${String(Math.round(share * 100))}% busy`,
    });
    return { late, share };
  }

  /** Writes that a load of `tab` (its first, or `-1` for its last) sent and has not heard of again. */
  unsettled(tab: string, which = 0): string[] {
    const settled = new Set(
      this.site.reports
        .filter(({ kind }) => kind === "ack" || kind === "error")
        .flatMap(({ ids }) => ids ?? []),
    );
    const page = this.site.of(tab, "load").at(which)?.load;
    return this.site
      .of(tab, "sent")
      .filter(({ load }) => load === page)
      .flatMap(({ ids }) => ids ?? [])
      .filter((id) => !settled.has(id));
  }

  /** Writes that failed and may have been stored, as their errors say. */
  uncertain(tab: string): string[] {
    return this.site
      .of(tab, "error")
      .filter((report) => report.ids !== undefined && !promisesNothingStored(report))
      .map(({ message }) => message ?? "");
  }

  /** What the tab's last read ended in. */
  async refused(tab: string, reason: string): Promise<void> {
    await expect
      .poll(() => this.site.of(tab, "error").at(-1), { timeout: 10_000 })
      .toMatchObject({ name: "SupersededError", reason });
  }

  acknowledged(builds: readonly Build[]): string[] {
    const ids = new Set(builds.map(({ id }) => id));
    return this.site.reports
      .filter(({ kind, build }) => kind === "ack" && ids.has(build))
      .flatMap((report) => report.ids ?? []);
  }

  /** Stops every tab's work and compares the store, read by `tab`, with what was acknowledged. */
  async audit(tab: string, builds: readonly Build[]): Promise<void> {
    for (const page of this.#pages.values())
      await page.evaluate(() => (window as TabWindow).minnowTab?.stop());
    const page = this.#pages.get(tab);
    if (page === undefined) throw new Error(`no tab ${tab}`);
    // The last writes settle before the rows are read; one may wait for a transaction of 1 s.
    const inFlight = () => [...this.#pages.keys()].flatMap((open) => this.unsettled(open, -1));
    for (const end = Date.now() + 5_000; inFlight().length > 0 && Date.now() < end;)
      await page.waitForTimeout(50);
    await page.waitForTimeout(300);
    const stored = await page.evaluate(() => (window as TabWindow).minnowTab?.ids() ?? []);
    const acknowledged = this.acknowledged(builds);
    expect(acknowledged.length, "the tabs wrote something").toBeGreaterThan(0);
    const present = new Set(stored);
    expect(acknowledged.filter((id) => !present.has(id))).toEqual([]);
    expect(stored.length, "no row is stored twice").toBe(present.size);
    for (const { kind, ids } of this.site.reports)
      if (kind === "sent" && ids?.length === 2)
        expect(present.has(ids[0] ?? ""), "a transaction is whole").toBe(present.has(ids[1] ?? ""));
    const denied = this.site.reports.filter(promisesNothingStored);
    expect(
      denied.flatMap(({ ids }) => ids ?? []).filter((id) => present.has(id)),
      "a write reported as not stored is not there",
    ).toEqual([]);
  }
}

export async function withApp(
  context: BrowserContext,
  store: TabConfig["store"],
  first: Build,
  body: (app: App) => Promise<void>,
): Promise<void> {
  const app = await App.start(context, store, first);
  try {
    await body(app);
  } catch (error) {
    const timeline = [...app.site.reports].sort((a, b) => a.t - b.t);
    await test.info().attach("timeline.json", { body: JSON.stringify(timeline) });
    throw error;
  } finally {
    for (const description of app.takeovers())
      test.info().annotations.push({ type: "older tab works again", description });
    app.site.close();
  }
}
