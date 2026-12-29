/**
 * An owner that steps down on slow storage. Law (connector.ts `OwnerHandle.stepDown`, election.ts
 * "Locks"): it may finish, for up to `STEP_DOWN_BOUND_MS`; other tabs wait for it, and their calls
 * succeed. An owner that is ended early costs no acknowledged commit, and the
 * next one takes over by itself: nobody has to reload the page.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { sleep } from "../async.test-support.js";
import { STEP_DOWN_BOUND_MS } from "../owner/election.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { SilentIdb } from "../storage/silent-idb.test-support.js";
import { FullStorageWorld, type Tab, type TabOptions } from "./full-storage.test-support.js";

vi.setConfig({ testTimeout: 60_000 });

let idb: SilentIdb;
let world: FullStorageWorld;
let tabs: Tab[];
let said: string[];
beforeEach(() => {
  idb = new SilentIdb();
  world = new FullStorageWorld({ store: "IndexedDB", durability: "strict" });
  world.wrap = (_, terminated) =>
    createIndexedDbBackend({
      name: "db",
      locks: world.locks,
      database: () => idb.open("db", terminated),
    });
  tabs = [];
  said = [];
  vi.spyOn(console, "error").mockImplementation((message) => said.push(String(message)));
});
afterEach(async () => {
  idb.recover();
  await Promise.allSettled(tabs.map(({ db }) => db.close()));
  vi.restoreAllMocks();
});

function open(options: TabOptions = {}): Tab {
  const tab = world.tab({ announcements: true, ...options });
  tabs.push(tab);
  return tab;
}

/** A tab that hosts the owner of 2,000 rows, whose close takes about 30 steps of storage. */
async function hosting(options: TabOptions = {}): Promise<Tab> {
  const tab = open(options);
  await tab.db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, pad TEXT)");
  await tab.db.execute(
    "INSERT INTO t SELECT g, repeat('x', 400) FROM generate_series(1, 2000) s(g)",
  );
  return tab;
}

const count = async ({ db }: Tab) =>
  (await db.query("SELECT count(*)::int AS n FROM t")).rows()[0]?.n;

for (const broker of ["a broker", "no broker"] as const)
  it(`lets the owner finish, and another tab with ${broker} waits for it`, async () => {
    const options = broker === "no broker" ? { openBroker: null } : {};
    const first = await hosting(options);
    idb.answer = () => 130;
    const began = performance.now();
    const closing = first.db.close();
    await sleep(100);
    const second = open(options);
    const asked = second.db.execute("INSERT INTO t VALUES (3000, 'new')");
    await closing;
    expect(performance.now() - began).toBeGreaterThan(3_500);
    await asked;
    expect(await count(second)).toBe(2_001);
    expect(said).toEqual([]);
  });

it("ends an owner that closes for too long, and a tab that waited has every row", async () => {
  // Without a broker a tab waits a shorter time: longer than this all the same.
  const first = await hosting({ openBroker: null });
  idb.answer = () => 900;
  const began = performance.now();
  const closing = first.db.close();
  await sleep(100);
  const asked = count(open({ openBroker: null }));
  await closing;
  expect(performance.now() - began).toBeLessThan(STEP_DOWN_BOUND_MS + 1_000);
  expect(said.join()).toMatch(/ended.*; the next one takes over/u);
  expect(said.join()).not.toMatch(/reload/u);
  idb.answer = () => "now";
  expect(await asked).toBe(2_000);
});
