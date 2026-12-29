import { expect } from "@playwright/test";
import type { Page } from "@playwright/test";
import {
  generateInteractionPlan,
  runInteractionPlan,
  type InteractionPlan,
  type PlanValue,
  type SimulatedConnection,
  type SimulatedExecuteResult,
  type SimulatedQueryResult,
  type SimulationDriver,
} from "../src/testing/interaction-simulator.js";
import { fromWireError, toWireError, type WireError } from "../src/next/owner/errors.js";
import { defaultErrorRegistry } from "../src/next/owner/error-registry.test-support.js";
import { requireWorkerOpfs, test } from "./fixtures.js";

/**
 * The interaction-plan simulator across real tabs over the 1.0 engine.
 *
 * Each plan connection is a real page on the same origin holding a 1.0 `MinnowDatabaseClient`
 * connected via the SharedWorker broker to one elected owner worker over a shared IndexedDB or
 * OPFS database. Concurrent rounds run across real tabs, reopens reconnect clients, and crash
 * faults terminate the active owner worker mid-flight to verify failover and durability.
 */
type StoreKind = "indexeddb" | "opfs";

const conformance = process.env.MINNOW_BROWSER_CONFORMANCE === "1";
const configuredSeedBase = process.env.MINNOW_BROWSER_INTERACTION_SEED_BASE;

function parseSeedBase(value: string | undefined): number | undefined {
  if (value === undefined) return undefined;
  const seed = Number(value);
  if (!Number.isSafeInteger(seed) || seed < 0 || seed > 0xffff_ffff) {
    throw new RangeError(
      "MINNOW_BROWSER_INTERACTION_SEED_BASE must be an integer from 0 through 4294967295",
    );
  }
  return seed;
}

const seedBase = parseSeedBase(configuredSeedBase);
const browserSeeds: Record<string, number> = {
  chromium: 0x5eed,
  firefox: 0xf1ef,
  webkit: 0x3eb5,
};
const browserSeedOffsets: Record<string, number> = {
  chromium: 0x9e37_79b9,
  firefox: 0x243f_6a88,
  webkit: 0xb7e1_5163,
};

function campaignSeed(browserName: string, campaign: "complete" | "crash"): number {
  const base =
    seedBase === undefined
      ? (browserSeeds[browserName] ?? browserSeeds.chromium ?? 0x5eed)
      : (seedBase + (browserSeedOffsets[browserName] ?? 0)) >>> 0;
  return campaign === "complete" ? (base ^ 0xa5a5_a5a5) >>> 0 : base;
}

function withoutFaults(plan: InteractionPlan): InteractionPlan {
  return {
    ...plan,
    interactions: plan.interactions.filter((interaction) => interaction.kind !== "fault"),
  };
}

interface TabFailure extends WireError {
  failed: true;
}

interface TabError {
  source: "window-error" | "unhandled-rejection";
  error: WireError;
}

type PageDiagnostic =
  | { readonly source: "console"; readonly message: string }
  | { readonly source: "pageerror"; readonly error: WireError };

interface DiagnosticCollectionFailure {
  readonly phase: "read-tab-errors" | "close-tab";
  readonly page: number;
  readonly error: WireError;
}

function rethrow<T>(value: T | TabFailure): T {
  if (typeof value === "object" && value !== null && "failed" in value) {
    throw fromWireError(value, defaultErrorRegistry);
  }
  return value;
}

interface Tab {
  execute(sql: string, params?: PlanValue[]): Promise<SimulatedExecuteResult | TabFailure>;
  query(sql: string, params?: PlanValue[]): Promise<SimulatedQueryResult | TabFailure>;
  reopen(): Promise<TabFailure | undefined>;
  terminateOwnerWorker(): boolean;
  crash(): Promise<void>;
  maintain(table: string): Promise<TabFailure | undefined>;
  close(): Promise<TabFailure | undefined>;
  pageErrors(): TabError[];
}
type TabWindow = typeof window & { simulatorTab: Tab };

async function openTab(
  page: Page,
  pages: readonly Page[],
  kind: StoreKind,
  name: string,
  collect: (errors: TabError[]) => void,
  crashedPages: Set<Page>,
): Promise<SimulatedConnection> {
  const load = async (): Promise<void> => {
    await page.goto("/packages/core/browser/interaction/");
    await expect(page.locator("#ready")).toHaveText("Interaction simulator tab ready");
    crashedPages.delete(page);
    await page
      .evaluate(
        async ({ kind, name }) => {
          const target = window as typeof window & {
            simulatorTab: { open(k: string, n: string): Promise<TabFailure | undefined> };
          };
          return target.simulatorTab.open(kind, name);
        },
        { kind, name },
      )
      .then(rethrow);
  };
  await load();
  let crashed = false;
  return {
    execute: async (sql, params) =>
      rethrow(
        await page.evaluate(
          ({ sql, params }) => (window as TabWindow).simulatorTab.execute(sql, params),
          { sql, params: params === undefined ? undefined : [...params] },
        ),
      ),
    query: async (sql, params) =>
      rethrow(
        await page.evaluate(
          ({ sql, params }) => (window as TabWindow).simulatorTab.query(sql, params),
          { sql, params: params === undefined ? undefined : [...params] },
        ),
      ),
    reopen: async () => {
      if (!crashed) {
        rethrow(await page.evaluate(() => (window as TabWindow).simulatorTab.reopen()));
        return;
      }
      crashed = false;
      collect(await page.evaluate(() => (window as TabWindow).simulatorTab.pageErrors()));
      await load();
    },
    crash: async () => {
      crashed = true;
      crashedPages.add(page);
      // Terminate the active owner worker wherever it is currently hosted, then crash this tab.
      for (const peer of pages) {
        if (peer === page) continue;
        await peer
          .evaluate(() => (window as TabWindow).simulatorTab.terminateOwnerWorker())
          .catch(() => false);
      }
      await page.evaluate(() => (window as TabWindow).simulatorTab.crash());
    },
    maintain: async (table) =>
      rethrow(
        await page.evaluate((table) => (window as TabWindow).simulatorTab.maintain(table), table),
      ),
  };
}

/**
 * Firefox logs a load that a page's end cut short, Playwright's own worker script among them: a
 * crash that lands while a worker starts reports that script, whatever the page did.
 */
const PLAYWRIGHT_WORKER_ERROR =
  '[JavaScript Error: "NS_BINDING_ABORTED: " {file: "chrome://juggler/';

/**
 * So does WebKit: a new page that takes the place of a crashed one cuts short the scripts of a worker
 * that the old one was starting.
 */
const WEBKIT_LOAD_CUT_SHORT =
  /^(?:Cannot load \S+ due to access control checks\.|Importing a module script failed\.)$/;

for (const store of ["indexeddb", "opfs"] as const satisfies readonly StoreKind[]) {
  for (const campaign of ["complete", "crash"] as const) {
    test(`${store}: the ${campaign} seeded interaction plan holds across real tabs`, async ({
      storageContext,
      browserName,
    }, info) => {
      test.setTimeout(600_000);
      const name = `interaction-${crypto.randomUUID()}`;
      const pages: Page[] = [];
      const pageDiagnostics: PageDiagnostic[] = [];
      // A reload wipes the errors a page recorded, so they are collected before each reload.
      const tabErrors: TabError[] = [];
      /** Until their next page is ready. */
      const crashedPages = new Set<Page>();
      const driver: SimulationDriver = {
        dropColumnTakesOwnObjects: true,
        open: async () => {
          const page = await storageContext.newPage();
          const isCutShort = (message: string): boolean =>
            browserName === "webkit" &&
            crashedPages.has(page) &&
            WEBKIT_LOAD_CUT_SHORT.test(message);
          page.on("console", (message) => {
            const text = message.text();
            if (message.type() !== "error" || isCutShort(text)) return;
            if (!text.startsWith(PLAYWRIGHT_WORKER_ERROR))
              pageDiagnostics.push({ source: "console", message: text });
          });
          page.on("pageerror", (error) => {
            if (!isCutShort(error.message))
              pageDiagnostics.push({ source: "pageerror", error: toWireError(error) });
          });
          pages.push(page);
          if (store === "opfs" && pages.length === 1) {
            await page.goto("/packages/core/browser/interaction/");
            await requireWorkerOpfs(page);
          }
          return openTab(
            page,
            pages,
            store,
            name,
            (errors) => tabErrors.push(...errors),
            crashedPages,
          );
        },
      };
      // Without faults a plan must run to its end with no lost commit race. Crashes are a campaign
      // of their own, so they cannot stand in for that.
      const seed = campaignSeed(browserName, campaign);
      const generated = generateInteractionPlan(seed, {
        length: conformance ? 800 : 220,
        connections: conformance ? 4 : 3,
        tables: 2,
        keySpace: conformance ? 32 : 16,
        dropColumnTakesOwnObjects: true,
        faultPoints: ["crash"],
      });
      const plan = campaign === "complete" ? withoutFaults(generated) : generated;
      await info.attach(`${store}-${campaign}-plan.json`, {
        contentType: "application/json",
        body: JSON.stringify(
          {
            browser: browserName,
            store,
            campaign,
            conformance,
            seed,
            seedBase,
            plan,
          },
          undefined,
          2,
        ),
      });
      let result: Awaited<ReturnType<typeof runInteractionPlan>> | undefined;
      let runFailure: { readonly error: unknown } | undefined;
      try {
        result = await runInteractionPlan(plan, driver);
      } catch (error) {
        runFailure = { error };
      }
      const collectionFailures: DiagnosticCollectionFailure[] = [];
      const collectTabErrors = async (): Promise<void> => {
        for (const [pageIndex, page] of pages.entries()) {
          try {
            tabErrors.push(
              ...(await page.evaluate(() => (window as TabWindow).simulatorTab.pageErrors())),
            );
          } catch (error) {
            collectionFailures.push({
              phase: "read-tab-errors",
              page: pageIndex,
              error: toWireError(error),
            });
          }
        }
      };
      const attachDiagnostics = (explicitCloseAttempted: boolean): Promise<void> =>
        info.attach(`${store}-${campaign}-diagnostics.json`, {
          contentType: "application/json",
          body: JSON.stringify(
            {
              browser: browserName,
              store,
              campaign,
              conformance,
              seed,
              result,
              runFailure: runFailure === undefined ? undefined : toWireError(runFailure.error),
              explicitCloseAttempted,
              pageDiagnostics,
              tabErrors,
              collectionFailures,
            },
            undefined,
            2,
          ),
        });
      if (runFailure !== undefined) {
        await collectTabErrors();
        await attachDiagnostics(false);
        throw runFailure.error;
      }
      const closeOutcomes = await Promise.allSettled(
        pages.map(async (page) =>
          rethrow(await page.evaluate(() => (window as TabWindow).simulatorTab.close())),
        ),
      );
      for (const [pageIndex, outcome] of closeOutcomes.entries()) {
        if (outcome.status === "rejected") {
          collectionFailures.push({
            phase: "close-tab",
            page: pageIndex,
            error: toWireError(outcome.reason),
          });
        }
      }
      await collectTabErrors();
      await attachDiagnostics(true);
      expect(collectionFailures).toEqual([]);
      if (result === undefined) throw new Error("Interaction plan returned no result");
      expect(result.faultsSkipped).toBe(0);
      if (campaign === "complete") {
        expect(result.faultsInjected).toBe(0);
      } else {
        expect(result.faultsInjected).toBeGreaterThan(0);
      }
      expect(result.transientsAccepted).toBe(0);
      expect(result.interactions).toBe(plan.interactions.length);
      expect(result.acceptedWrites).toBeGreaterThan(10);
      expect(result.checkpoints).toBeGreaterThan(0);
      if (campaign === "complete") expect(result.rejectedConflicts).toBe(0);
      expect(pageDiagnostics).toEqual([]);
      expect(tabErrors).toEqual([]);
    });
  }
}
