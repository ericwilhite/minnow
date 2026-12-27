/**
 * A deploy that older code of the app cannot work with. Law: `appVersion` and `minAppVersion` in
 * client-connect.ts, engine/workers.mdx "Changes that older tabs cannot work with": from the moment
 * the new tab is ready, no older tab reads or writes the database, and none loses work it was told
 * is stored.
 */
import { afterEach, beforeEach, expect, it } from "vitest";
import { sleep, until } from "../async.test-support.js";
import type { ClientConnectionOptions } from "../owner/client-connect.js";
import { SupersededError } from "../owner/errors.js";
import { FullStorageWorld, type Tab } from "./full-storage.test-support.js";

let world: FullStorageWorld;
let tabs: Tab[];
beforeEach(() => {
  world = new FullStorageWorld({ store: "IndexedDB", durability: "strict" });
  tabs = [];
});
afterEach(async () => {
  await Promise.allSettled(tabs.map(({ db }) => db.close()));
});

function open(options: Partial<ClientConnectionOptions> = {}): Tab {
  const tab = world.tab({ announcements: true, ...options });
  tabs.push(tab);
  return tab;
}

const superseded = (tab: Tab) =>
  expect(tab.db.query("SELECT 1")).rejects.toMatchObject({
    name: "SupersededError",
    reason: "appVersion",
  });

it("ends every older tab, and only once their work is done, before the new one is ready", async () => {
  const old = open({ appVersion: 6 });
  await old.db.execute("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)");
  await old.db.execute("INSERT INTO t VALUES (1, 'a')");
  const unversioned = open();
  const accepted = open({ appVersion: 7 });
  const live = unversioned.db.liveQuery("SELECT name FROM t");
  const errors: unknown[] = [];
  live.subscribe(() => {
    const snapshot = live.getSnapshot();
    if (snapshot.status === "error") errors.push(snapshot.error);
  });
  await until(() => live.getSnapshot().status === "ready");
  await accepted.db.ready();
  let go: () => void = () => undefined;
  const gate = new Promise<void>((resolve) => (go = resolve));
  let began = false;
  const transaction = unversioned.db.transaction(async (tx) => {
    await tx.execute("INSERT INTO t VALUES (2, 'b')");
    began = true;
    await gate;
    await tx.execute("INSERT INTO t VALUES (3, 'c')");
  });
  await until(() => began);
  const next = open({ appVersion: 8, minAppVersion: 7 });
  let ready = false;
  const renamed = next.db.ready().then(() => {
    ready = true;
    return next.db.execute("ALTER TABLE t RENAME COLUMN name TO title");
  });
  await sleep(150);
  expect(ready).toBe(false);
  go();
  await transaction;
  await renamed;
  await superseded(old);
  await superseded(unversioned);
  const titles = await accepted.db.query("SELECT title FROM t ORDER BY id");
  expect(titles.rows()).toEqual([{ title: "a" }, { title: "b" }, { title: "c" }]);
  expect(old.db.status).toBe("superseded");
  await until(() => errors.length > 0);
  // Not the error of a query whose column is gone.
  expect(errors).toEqual([expect.any(SupersededError)]);
});

it("an older tab ends too when the tab that hosts is new enough", async () => {
  const host = open({ appVersion: 7 });
  await host.db.ready();
  const old = open({ appVersion: 6 });
  await old.db.ready();
  await open({ appVersion: 8, minAppVersion: 7 }).db.ready();
  await superseded(old);
  await host.db.query("SELECT 1");
});

it("an older tab that comes later is superseded at once, also after the owner changed", async () => {
  const first = open({ appVersion: 8, minAppVersion: 7 });
  await first.db.ready();
  await superseded(open({ appVersion: 6 }));
  const second = open({ appVersion: 9, minAppVersion: 7 });
  await second.db.ready();
  expect(second.starts).toBe(0);
  await first.db.close();
  await second.db.query("SELECT 1");
  await superseded(open());
});

it("a new tab beside tabs that are all new enough changes nothing for them", async () => {
  const old = open({ appVersion: 7 });
  await old.db.ready();
  const next = open({ appVersion: 9, minAppVersion: 7 });
  await next.db.ready();
  await old.db.query("SELECT 1");
  expect([old.starts, next.starts]).toEqual([1, 0]);
});

it.each([
  [{ appVersion: 1.5 }],
  [{ appVersion: -1 }],
  [{ appVersion: 3, minAppVersion: 4 }],
  [{ minAppVersion: 1 }],
])("refuses %j: it could never connect, or not be compared", (versions) => {
  expect(() => open(versions)).toThrow(RangeError);
});
