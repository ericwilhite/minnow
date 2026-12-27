import { deepStrictEqual } from "node:assert/strict";
import { expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../testing/heavy-test-timeout.js";
import { createReach } from "../../testing/reach.js";
import { SimLocks } from "../storage/sim-disk.js";
import { openDirectory } from "./directory-compat-api.js";
import { DirectoryFiles } from "./directory-fixture-files.js";
import { currentDirectoryFixture, expected, partition } from "./directory-current.test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });

/** Every tail 0 to 4095 and the carry into a full page, in ranges a test each can finish. */
const TAILS = [0, 1024, 2048, 3072].map((from) => {
  const to = from + 1024;
  return { from, to, state: `tails ${String(from)} to ${String(to)}` };
});

const reach = createReach("next-directory-compat-fixtures", [
  "reused packed tail",
  "partial extent retained after edit",
  "shared extent carry retired",
  "full-page carry",
  "full-page plus tail",
  ...TAILS.map(({ state }) => state),
]);

for (const n of [4095, 4099])
  it(`reused packed-${String(n)} opens, normalizes, writes and reopens`, async () => {
    reach.beginHistory();
    const native = DirectoryFiles.load(
      await currentDirectoryFixture(n === 4095 ? "packed-4095" : "packed-4099"),
    );
    const gate = new SimLocks();
    const db = await openDirectory(native, gate);
    try {
      deepStrictEqual(await db.rows(), expected(n));
      deepStrictEqual(
        (await db.pages()).map((p) => p.groupCount),
        n === 4095 ? [4095] : [4096, 3],
      );
      await db.insert([n]);
      await db.settle();
      deepStrictEqual(
        (await db.pages()).map((p) => p.groupCount),
        partition(n + 1),
      );
      await db.space.audit();
    } finally {
      await db.close();
    }
    expect(db.governor.usedBytes).toBe(0);
    const again = await openDirectory(native, gate);
    try {
      deepStrictEqual(await again.rows(), expected(n + 1));
      await again.insert([n + 1]);
      await again.settle();
      deepStrictEqual(
        (await again.pages()).map((p) => p.groupCount),
        partition(n + 2),
      );
      await again.space.audit();
    } finally {
      await again.close();
    }
    expect(again.governor.usedBytes).toBe(0);
    reach.reach("reused packed tail");
  }, 120_000);

it("edits only the last page of a shared partial extent, then carries it", async () => {
  reach.beginHistory();
  const native = DirectoryFiles.load(await currentDirectoryFixture("packed-0"));
  const gate = new SimLocks();
  const db = await openDirectory(native, gate);
  try {
    await db.insert(expected(7));
    await db.settle();
    const before = await db.pages();
    deepStrictEqual(
      before.map((p) => p.groupCount),
      [4, 2, 1],
    );
    expect(new Set(before.map((p) => p.ref.extent.offset)).size).toBe(1);
    await db.delete(6);
    await db.settle();
    const after = await db.pages();
    deepStrictEqual(after.slice(0, 2), before.slice(0, 2));
    expect(after[2]?.ref.extent.offset).not.toBe(before[2]?.ref.extent.offset);
    await db.space.audit();
    reach.reach("partial extent retained after edit");
  } finally {
    await db.close();
  }
  expect(db.governor.usedBytes).toBe(0);
  const again = await openDirectory(native, gate);
  try {
    deepStrictEqual(await again.rows(), expected(6));
    await again.stamp(9);
    await again.insert([7]);
    await again.settle();
    deepStrictEqual(
      (await again.pages()).map((p) => p.groupCount),
      [8],
    );
    await again.space.audit();
  } finally {
    await again.close();
  }
  expect(again.governor.usedBytes).toBe(0);
  const reopened = await openDirectory(native, gate);
  try {
    deepStrictEqual(await reopened.rows(), [...expected(6), 7]);
    expect(await reopened.takeStamp()).toBe(10);
    await reopened.space.audit();
  } finally {
    await reopened.close();
  }
  expect(reopened.governor.usedBytes).toBe(0);
  reach.reach("shared extent carry retired");
}, 120_000);

it("canonical all-bits tail carries into a full page and reopens cleanly", async () => {
  reach.beginHistory();
  const files = DirectoryFiles.load(await currentDirectoryFixture("packed-0")),
    locks = new SimLocks();
  const initial = await openDirectory(files, locks);
  try {
    await initial.insert(expected(4095));
    await initial.settle();
    deepStrictEqual(
      (await initial.pages()).map((p) => p.groupCount),
      partition(4095),
    );
    await initial.stamp(4095);
  } finally {
    await initial.close();
  }
  expect(initial.governor.usedBytes).toBe(0);
  const current = await openDirectory(files, locks);
  try {
    deepStrictEqual(await current.rows(), expected(4095));
    expect(await current.takeStamp()).toBe(4096);
    await current.insert([4095]);
    await current.settle();
    deepStrictEqual(
      (await current.pages()).map((p) => p.groupCount),
      [4096],
    );
    await current.space.audit();
  } finally {
    await current.close();
  }
  expect(current.governor.usedBytes).toBe(0);
  const next = await openDirectory(files, locks);
  try {
    deepStrictEqual(await next.rows(), expected(4096));
    await next.insert([4096]);
    await next.settle();
    deepStrictEqual(
      (await next.pages()).map((p) => p.groupCount),
      [4096, 1],
    );
    await next.space.audit();
  } finally {
    await next.close();
  }
  expect(next.governor.usedBytes).toBe(0);
  const reopened = await openDirectory(files, locks);
  try {
    deepStrictEqual(await reopened.rows(), expected(4097));
    await reopened.space.audit();
  } finally {
    await reopened.close();
  }
  expect(reopened.governor.usedBytes).toBe(0);
  reach.reach("full-page carry");
  reach.reach("full-page plus tail");
}, 120_000);

/** Whether the directory is closed and opened at `count` groups: with one page, with two, with
 * nearly every page a tail can have, at every short tail and at a spread of the rest. */
function reopens(count: number): boolean {
  const pages = partition(count).length;
  return count <= 64 || pages <= 2 || pages >= 11 || count % 61 === 0;
}

for (const { from, to, state } of TAILS)
  it(`publishes one group at a time over ${state}, canonical and reopened`, async () => {
    reach.beginHistory();
    const files = DirectoryFiles.load(await currentDirectoryFixture("packed-0")),
      locks = new SimLocks();
    let db = await openDirectory(files, locks);
    try {
      if (from > 0) {
        await db.insert(expected(from));
        await db.settle();
      }
      deepStrictEqual(
        (await db.pages()).map((p) => p.groupCount),
        partition(from),
      );
      for (let count = from + 1; count <= to; count++) {
        await db.insert([count - 1]);
        await db.settle();
        deepStrictEqual(
          (await db.pages()).map((p) => p.groupCount),
          partition(count),
        );
        if (!reopens(count)) continue;
        await db.stamp(count);
        await db.space.audit();
        await db.close();
        expect(db.governor.usedBytes).toBe(0);
        db = await openDirectory(files, locks);
        deepStrictEqual(
          (await db.pages()).map((p) => p.groupCount),
          partition(count),
        );
        expect(await db.takeStamp()).toBe(count + 1);
        deepStrictEqual(await db.rows(), expected(count));
      }
      await db.space.audit();
    } finally {
      await db.close();
    }
    expect(db.governor.usedBytes).toBe(0);
    reach.reach(state);
  });

it("reached current-fixture, shared-edit, boundary, and exhaustive tail states", () =>
  reach.assertReached());
