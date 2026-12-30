/**
 * Pin identity, pin retirement on holder service, and throwing pin callbacks over the governor
 * and `ReaderRegistry`.
 *
 * Law (GOVERNOR-WAIT-POLICY points 5–6; `LentHoldings.retained`: the owner's grants hold too what
 * the statements' snapshots pin; `memory/README.md` "Holder inventory"): a statement is refused
 * 53200 only when the order could not serve it once everything finite is released. A queued
 * holder's pin is retired when it is served (its statement goes on and closes its snapshot), and
 * its owner's figure is read again at the pins left; a hold that two snapshots keep is counted
 * once when they report it by identity (`WaitingHoldings.pins`). A callback that throws counts as
 * unknown, never as a larger bound.
 */
import { build } from "esbuild";
// eslint-disable-next-line no-restricted-imports -- Test-only: the browser build, evaluated without Node.
import { runInNewContext } from "node:vm";
import { afterEach, expect, it } from "vitest";
import { preparationGovernor } from "../exec/preparation.js";
import {
  Governor,
  type Grant,
  type LentHoldings,
  type PinSet,
  type PinSpace,
  type WaitingHoldings,
} from "../memory/governor.js";
import { ReaderRegistry, ViewPinSpace } from "../write/state.js";

const M = 1 << 20;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
const outcome = (promise: Promise<Grant | readonly Grant[]>) =>
  promise.then(
    (served) => {
      const grants: readonly Grant[] = "close" in served ? [served] : served;
      for (const grant of grants) grant.close();
      return "served";
    },
    (error: unknown) => String((error as { sqlState?: string }).sqlState ?? error),
  );

afterEach(() => {
  Governor.stallAfterMs = null;
});

/** Retired-pin case: a 6 MiB hold only the cursor's snapshot keeps. */
async function retiredPin(bounded: boolean) {
  const g = new Governor(20 * M);
  const take = (label: string, n: number) =>
    g.admit({ label, minimumBytes: n * M, spillable: false });
  const w = await take("writer", 8),
    r = await take("reader holds", 2),
    f = await take("finite", 7.5);
  const readers = new ReaderRegistry();
  const cursorView = readers.open();
  readers.holdUntilOlderClose(
    () => w.release(6 * M),
    () => 6 * M,
  );
  // Opened after the hold: it keeps none of it.
  const late = readers.open();
  const owner: LentHoldings = { grants: [w], retained: (p) => Math.max(0, w.held - p) };
  const chain = g.openHolderChain("writer", "writer");
  chain.transactionOpen = true;
  const cursor = outcome(
    g.admit({
      label: "cursor",
      holdsCredit: chain,
      minimumBytes: M,
      spillable: false,
      holdings: () => ({
        grants: [],
        lent: owner,
        pinned: () => readers.blockedBytes([cursorView]),
      }),
    }),
  ).then((result) => {
    readers.close(cursorView);
    return result;
  });
  const own = (): WaitingHoldings => ({ grants: [r], pinned: () => readers.blockedBytes([late]) });
  const bound = g.servableNow(own()) / M;
  const reader = outcome(
    g.admit({
      label: "reader",
      minimumBytes: 11 * M,
      spillable: false,
      ...(bounded ? { holdings: own } : {}),
    }),
  );
  f.close();
  const results = await Promise.all([cursor, reader]);
  readers.close(late);
  w.close();
  r.close();
  chain.close();
  return { bound, results, used: g.usedBytes };
}

it("retires a served holder's sole pin: its owner keeps only the pins left", async () => {
  const bounded = await retiredPin(true),
    unbounded = await retiredPin(false);
  expect(unbounded.results).toEqual(["served", "served"]);
  // Before: the cursor's 6 MiB pin counted for the whole walk (bound 9.5 MiB, refused).
  expect(bounded.bound).toBe(15.5);
  expect(bounded.results).toEqual(["served", "served"]);
  expect([bounded.used, unbounded.used]).toEqual([0, 0]);
});

/** Shared-pin case: two snapshots keeping the same 6 MiB hold. */
async function sharedPin(bounded: boolean) {
  const g = new Governor(20 * M);
  const take = (label: string, n: number) =>
    g.admit({ label, minimumBytes: n * M, spillable: false });
  const w = await take("writer", 8),
    r = await take("reader holds", 2),
    f = await take("finite", 5);
  const readers = new ReaderRegistry();
  const space = new ViewPinSpace(readers, undefined);
  const owner: LentHoldings = {
    grants: [w],
    pins: space,
    retained: (p) => Math.max(0, w.held - p),
  };
  const chain = g.openHolderChain("writer", "writer");
  chain.transactionOpen = true;
  const cursorView = readers.open(),
    readerView = readers.open();
  readers.holdUntilOlderClose(
    () => w.release(6 * M),
    () => 6 * M,
  );
  const cursor = outcome(
    g.admit({
      label: "statement cursor",
      minimumBytes: 6 * M,
      spillable: false,
      holdsCredit: chain,
      holdings: () => ({ grants: [], lent: owner, pins: () => space.of([cursorView], []) }),
    }),
  );
  const own = (): WaitingHoldings => ({ grants: [r], pins: () => space.of([readerView], []) });
  const bound = g.servableNow(own()) / M;
  const reader = outcome(
    g.admit({
      label: "independent reader",
      minimumBytes: M,
      spillable: false,
      ...(bounded ? { holdings: own } : {}),
    }),
  );
  const both = space.union([space.of([cursorView], []), space.of([readerView], [])]) / M;
  f.close();
  const results = await Promise.all([cursor, reader]);
  readers.close(cursorView);
  readers.close(readerView);
  w.close();
  r.close();
  chain.close();
  return { bound, both, results, used: g.usedBytes };
}

it("counts a hold two snapshots keep once, by identity", async () => {
  const bounded = await sharedPin(true),
    unbounded = await sharedPin(false);
  expect(unbounded.results).toEqual(["served", "served"]);
  expect(bounded.both).toBe(6);
  // Before: each snapshot's 6 MiB counted (bound 0, refused).
  expect(bounded.bound).toBeGreaterThanOrEqual(1);
  expect(bounded.results).toEqual(["served", "served"]);
  expect([bounded.used, unbounded.used]).toEqual([0, 0]);
});

it("counts a holder whose pin report throws as naming nothing, never as 0", async () => {
  const g = new Governor(20 * M),
    chain = g.openHolderChain("load", "owner");
  const input = await g.admit({ label: "kept input", minimumBytes: 6 * M, spillable: false });
  const other = await g.admit({ label: "finite", minimumBytes: 9 * M, spillable: false });
  const stop = new AbortController();
  let fault = false;
  const load = outcome(
    g.admit({
      label: "load",
      minimumBytes: 5 * M,
      spillable: false,
      holdsCredit: chain,
      signal: stop.signal,
      holdings: () => ({
        grants: [],
        pinned: () => {
          if (fault) throw new Error("lost input figure");
          return input.held;
        },
      }),
    }),
  );
  await turn();
  fault = true;
  // The load cannot fit beside what is held now (6 + 9 + 5 > 17.5): unknown, at most 0.
  // Before: its pin read as 0 (bound 17.5 MiB).
  expect(g.servableNow({ grants: [] })).toBeLessThanOrEqual(0);
  g.give(0);
  expect(await load).toBe("XX000");
  input.close();
  other.close();
  chain.close();
  expect(g.usedBytes).toBe(0);
});

it("refuses a holder whose owner's figure throws only at a waiter's pin (typed)", async () => {
  const g = new Governor(20 * M),
    chain = g.openHolderChain("writer", "writer");
  const w = await g.admit({ label: "writer", minimumBytes: 6 * M, spillable: false });
  const f = await g.admit({ label: "finite", minimumBytes: 10 * M, spillable: false });
  // The waiter's pin by identity in the owner's space, as the engine reports it (a figure pin of a
  // statement lending none counts beside every owner under R*).
  const space: PinSpace = { union: (sets) => (sets.length > 0 ? M : 0) };
  const pin: PinSet = { space };
  let throws = 0;
  const holder = outcome(
    g.admitGroup({
      label: "maintenance",
      grants: [{ label: "h", minimumBytes: 5 * M, spillable: false }],
      holdsCredit: chain,
      owner: {
        grants: [w],
        pins: space,
        retained: (p) => {
          if (p > 0) {
            throws += 1;
            throw new Error("cannot measure");
          }
          return w.held;
        },
      },
      returns: () => [],
    }),
  );
  const reader = outcome(
    g.admit({
      label: "reader",
      minimumBytes: M,
      spillable: false,
      holdings: () => ({ grants: [], pins: () => pin }),
    }),
  );
  await turn();
  f.close();
  const results = await Promise.all([holder, reader]);
  w.close();
  chain.close();
  expect(throws).toBeGreaterThan(0);
  // Before: the cached walk kept the figure at pin 0 and served the holder.
  expect(results[0]).toBe("XX000");
  expect(g.usedBytes).toBe(0);
});

it("checks an unreported holder routed through the preparation facade", async () => {
  const g = new Governor(20 * M),
    chain = g.openHolderChain("engine", "writer");
  const kept = await g.admit({ label: "held by caller", minimumBytes: 10 * M, spillable: false });
  const p = preparationGovernor(g);
  if (p === null) throw new Error("no preparation facade");
  p.besides(() => ({ grants: [] }));
  const stop = new AbortController();
  const work = outcome(
    p.admit({
      label: "growth keeping its own grant",
      holdsCredit: chain,
      minimumBytes: 8 * M,
      spillable: false,
      signal: stop.signal,
    }),
  );
  // Before: supplied with the query's holdings, it queued (and ended on the abort).
  const first = await Promise.race([work, turn().then(() => "queued")]);
  stop.abort(new Error("cleanup"));
  await work;
  kept.close();
  p.close();
  chain.close();
  expect(first).toBe("XX000");
  expect(g.usedBytes).toBe(0);
});

it("checks an unreported holder in the browser test build", async () => {
  // The browser lanes' build (read at run time: it lies outside this package's project).
  const configUrl = new URL("../../../../../vite.library.config.ts", import.meta.url).href;
  const { default: libraryConfig } = (await import(/* @vite-ignore */ configUrl)) as {
    default: { define: Record<string, string> };
  };
  const define = libraryConfig.define;
  const bundle = await build({
    entryPoints: [new URL("../memory/governor.ts", import.meta.url).pathname],
    bundle: true,
    write: false,
    platform: "browser",
    format: "iife",
    globalName: "memory",
    define,
  });
  const context: { memory?: { Governor: typeof Governor } } & Record<string, unknown> = {
    TextEncoder,
    TextDecoder,
    queueMicrotask,
    performance,
    console,
    setTimeout,
    clearTimeout,
  };
  runInNewContext(bundle.outputFiles[0]?.text ?? "", context);
  const Bundled = context.memory?.Governor;
  if (Bundled === undefined) throw new Error("no bundled governor");
  const g = new Bundled(20 * M),
    chain = g.openHolderChain("engine", "writer");
  const result = await outcome(
    g.admit({ label: "no report", holdsCredit: chain, minimumBytes: 1, spillable: false }),
  );
  chain.close();
  expect(result).toBe("XX000");
  expect(g.usedBytes).toBe(0);
});

/**
 * A bound never promises room behind a holder that cannot fit. Retired pin: a served statement
 * holder's 4 MiB pin lies in an 8 MiB account the owner's next queued job keeps whole; retiring the
 * pin reads the owner's figure again at the pins left, so the account still counts 8. Two owners: a
 * figure pin lies in neither account and counts on top of both.
 */
for (const [which, label] of [
  ["retired", "retired pin inside retained owner account"],
  ["two owners", "figure pin beside two owners"],
] as const)
  it(`${label}: promises no room behind a holder that cannot fit`, async () => {
    const g = new Governor(20 * M);
    const a = g.openHolderChain("A", "owner"),
      b = g.openHolderChain("B", "owner");
    const take = (name: string, n: number) =>
      g.admit({ label: name, minimumBytes: n * M, spillable: false });
    const A = await take("A", which === "retired" ? 8 : 6),
      B = await take("B", which === "retired" ? 0 : 8);
    const S = await take("S", 2),
      F = await take("finite", which === "retired" ? 6 : 1);
    const figure = (grant: typeof A): LentHoldings => ({
      grants: [grant],
      retained: (p) => Math.max(0, grant.held - p),
    });
    const stop = new AbortController();
    const jobs: Array<Promise<string>> = [];
    const add = (name: string, bytes: number, options: Record<string, unknown>) =>
      jobs.push(
        outcome(
          g.admitGroup({
            label: name,
            grants: [{ label: name, minimumBytes: bytes * M, spillable: false }],
            signal: stop.signal,
            ...options,
          }),
        ),
      );
    if (which === "retired") {
      add("statement", 2, {
        holdsCredit: a,
        holdings: () => ({ grants: [], lent: figure(A), pinned: () => 4 * M }),
      });
      add("owner", 8, { holdsCredit: a, owner: figure(A), returns: () => [] });
    } else {
      add("B0", 1, {
        holdsCredit: b,
        owner: figure(B),
        returns: () => [],
        holdings: () => ({ grants: [S] }),
      });
      add("A", 1, { holdsCredit: a, owner: figure(A), returns: () => [] });
      add("B1", 4, { holdsCredit: b, owner: figure(B), returns: () => [] });
    }
    await turn();
    const bound = g.servableNow({ grants: [S], pinned: () => (which === "retired" ? 0 : 4 * M) });
    stop.abort(new Error("cleanup"));
    await Promise.all(jobs);
    for (const grant of [A, B, S, F]) grant.close();
    a.close();
    b.close();
    expect(bound).toBeLessThanOrEqual(0);
    expect(g.usedBytes).toBe(0);
  });
