/**
 * The paged group directory under the write path (format/manifest-codec.ts "paged group
 * directory"): a table past one full page of groups keeps that page across flushes, rewrites it
 * when a deletion folds into one of its groups, retires exactly the directory extents no longer
 * used (the extent audit), and reopens with every row.
 */
import type { Grant } from "../memory/governor.js";
import { onGroupWait, watchGrants } from "./test-support.js";
import { PIN_HEADER_BYTES } from "../storage/root-pins.js";
import { GroupDirectory } from "./groups.js";
import { describe, expect, it } from "vitest";
import { decodeGroupIndex, GROUPS_PER_PAGE, parseCharge } from "../format/manifest-codec.js";
import { packLocator } from "../vector/locator.js";
import { need } from "./bytes.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  rowsOf,
  tableInput,
} from "./test-support.js";

const ROWS_PER_GROUP = 2;

describe("paged group directory", () => {
  it("a snapshot holds the group roots it read, charged to its budget, until released", async () => {
    const harness = new Harness("strict", "memory", ROWS_PER_GROUP);
    const path = await harness.open();
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("h", [column("id", INT, false)]),
          })
        ).id ?? 0;
    });
    for (const pair of [
      [1, 2],
      [3, 4],
      [5, 6],
    ])
      await autocommit(path, (s) => s.table(t).insert(batch(ints(pair)), null));
    await path.quiesce();
    let charged = 0;
    const budget = {
      allocate: (bytes: number) => {
        charged += bytes;
        return true;
      },
      free: (bytes: number) => {
        charged -= bytes;
      },
    };
    const view = path.pin();
    const table = view.table(t, { budget });
    const groups = table.segments.filter((segment) => segment.kind === "group");
    expect(groups.length).toBeGreaterThanOrEqual(2);
    for (const segment of groups) await segment.root();
    expect(charged).toBeGreaterThan(0);
    view.release();
    expect(charged).toBe(0);
    await harness.close();
  });

  it("keeps full pages, rewrites a changed one, retires the old blobs, and reopens", async () => {
    const harness = new Harness("relaxed", "memory", ROWS_PER_GROUP);
    let path = await harness.open();
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("g", [column("id", INT, false)]),
          })
        ).id ?? 0;
    });
    const groups = GROUPS_PER_PAGE + 3;
    const rows = groups * ROWS_PER_GROUP;
    // The memtables still hold two rows each. Fill the first page in batches rather than
    // publishing thousands of intermediate roots before reaching the first full page.
    const insert = (first: number, count: number) =>
      autocommit(path, (s) =>
        s.table(t).insert(batch(ints(Array.from({ length: count }, (_, i) => first + i))), null),
      );
    const firstPage = async (expectedGroups: number) => {
      const budget = { allocate: () => true, free: () => undefined };
      const table = need(path.state().root.tables.find((entry) => entry.tableId === t));
      expect(table.groupCount, "every group was published").toBe(expectedGroups);
      const lease = await harness.space.read([table.groups], { budget });
      try {
        return need(decodeGroupIndex(need(lease.bytes[0]), budget).value[0]);
      } finally {
        lease.release();
      }
    };
    const pageRows = GROUPS_PER_PAGE * ROWS_PER_GROUP;
    for (let first = 0; first < pageRows; first += 512)
      await insert(first, Math.min(512, pageRows - first));
    await path.recycleLog();
    await path.quiesce();
    const full = await firstPage(GROUPS_PER_PAGE);
    expect(full.groupCount).toBe(GROUPS_PER_PAGE);
    await insert(pageRows, rows - pageRows);
    await path.recycleLog();
    await path.quiesce();
    expect(await firstPage(groups), "the append kept the full page").toEqual(full);
    expect(path.statistics(t)?.rowCount).toBe(rows);
    await harness.space.audit();
    // A deletion in the first page's last group: that page is rewritten at the next flush.
    const last = packLocator(GROUPS_PER_PAGE - 1, ROWS_PER_GROUP - 1);
    await autocommit(path, (s) => s.table(t).delete(batch(locators([last], t)), null));
    await autocommit(path, (s) => s.table(t).insert(batch(ints([rows, rows + 1])), null));
    // Flush that group without switching logs: the previous root still protects its page,
    // and reopen must replay this last row.
    await insert(rows + 2, 1);
    await path.quiesce();
    expect((await firstPage(groups + 1)).ref, "the deletion rewrote the full page").not.toEqual(
      full.ref,
    );
    await harness.space.audit();
    await harness.close();
    const started = performance.now();
    path = await harness.open();
    // Gate A tracks reopen time against directory size (target: ≤ 500 ms at 5M rows).
    console.info(
      `reopen with ${String(groups + 1)} groups: ${(performance.now() - started).toFixed(0)} ms, resident metadata ${String(path.residentMetadataBytes)} B`,
    );
    // Row 8,200 must come back from the log, not from a group a close-time checkpoint wrote.
    await firstPage(groups + 1);
    const view = path.pin();
    const ids = (await rowsOf(view, t)).map((row) => Number(row[0]));
    view.release();
    expect(ids.sort((a, b) => a - b)).toEqual(
      Array.from({ length: rows + 3 }, (_, i) => i).filter((id) => id !== pageRows - 1),
    );
    await harness.space.audit();
    await harness.close();
  }, 300_000);
});

describe("resident directory memory (review B3-p2a-2 #1)", () => {
  it("charges the directory a table keeps resident, and an open that does not fit waits for a temporary holder", async () => {
    const harness = new Harness("relaxed", "memory", ROWS_PER_GROUP);
    // Every cache registered with the governor, so evictable bytes can be told from the rest.
    const caches: Array<{ readonly evictableBytes: number }> = [];
    const register = harness.governor.registerCache.bind(harness.governor);
    harness.governor.registerCache = (cache) => {
      caches.push(cache);
      return register(cache);
    };
    // The engine's resident-metadata grant, to check its charge is real (not only reported).
    const metadata: { grant: { readonly allocated: number } | null } = { grant: null };
    // The harness's startup grant, which returns its idle credit once the write path is opening.
    let startup: Grant | null = null;
    watchGrants(harness.governor, (grant) => {
      if (grant.label === "write path metadata") metadata.grant = grant;
      if (grant.label === "startup") startup = grant;
    });
    const fixed = () =>
      harness.governor.usedBytes - caches.reduce((sum, cache) => sum + cache.evictableBytes, 0);
    let path = await harness.open();
    const snapshotCredit = () => {
      const stats = harness.space.stats;
      expect(stats.pinCount).toBe(1);
      expect(stats.oldestPin?.label).toBe("current state");
      return PIN_HEADER_BYTES + 2 * "current state".length;
    };
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("m", [column("id", INT, false)]),
          })
        ).id ?? 0;
    });
    const groups = 600;
    for (let id = 0; id < groups * ROWS_PER_GROUP; id += ROWS_PER_GROUP) {
      const tx = await path.begin();
      const s = tx.statement({ rules: () => ({ check: () => null, generate: () => undefined }) });
      await s.table(t).insert(batch(ints([id, id + 1])), null);
      await s.end();
      await tx.commit(null);
    }
    await path.quiesce();
    const grown = path.residentMetadataBytes;
    // At least the directory's exact charge (groups.ts) on top of the root's.
    expect(grown).toBeGreaterThanOrEqual(GroupDirectory.buildCharge(groups));
    // Each publish charged its growth on the grant itself.
    expect(metadata.grant?.allocated).toBe(grown + snapshotCredit());
    await harness.close();
    const baseline = fixed();
    // What the open holds once its owner minimum is admitted and the harness's startup grant has
    // returned its idle credit: storage's fixed holdings, the startup remainder and the owner's
    // complete minimum. Later growth (the directory's charge beyond the metadata minimum, warm
    // windows kept from free memory) is netted from the owner's own idle forecasts, so it is not
    // room the open must find.
    let needed = 0;
    const stopWatching = harness.governor.observeGrants((event) => {
      if (event.label !== "write owner minimum") return;
      const held: Grant | null = startup;
      const idle = held === null ? 0 : held.held - held.allocated - held.loaned;
      needed = fixed() - baseline - idle;
    });
    try {
      path = await harness.open();
    } finally {
      stopWatching();
    }
    expect(needed).toBeGreaterThan(0);
    const opened = path.residentMetadataBytes;
    // The same directory, charged again at open, before it was materialized.
    expect(opened).toBe(grown);
    expect(metadata.grant?.allocated).toBe(opened + snapshotCredit());
    await harness.close();
    const governor = harness.governor;
    // Caches give way under pressure: only the fixed holdings count.
    const room = governor.capBytes - governor.reserveBytes - fixed();
    // Ballast leaves room for everything the open must admit except half the directory's charge.
    const ballast = await governor.admit({
      label: "ballast",
      minimumBytes: room - needed + Math.floor(opened / 2),
      spillable: false,
    });
    // PROPOSAL "One memory governor": temporary competing holdings wait, never refuse. The
    // ballast is released only once the open is queued behind it: still queued after the
    // harness's own startup release, which runs in the same task (no timer decides that).
    const admissions = onGroupWait(governor, "write owner minimum", () => {
      ballast.close();
    });
    try {
      path = await harness.open();
    } finally {
      ballast.close();
    }
    expect(admissions.waits, "the open waited for the ballast").toBe(1);
    expect(admissions.immediate + admissions.refused).toBe(0);
    expect(path.residentMetadataBytes).toBe(opened);
    expect(metadata.grant?.allocated).toBe(opened + snapshotCredit());
    // Dropping the table returns its directory's charge (no older reader holds it).
    await autocommit(path, (s) => s.changeCatalog({ kind: "dropTable", tableId: t }));
    expect(metadata.grant?.allocated).toBe(path.residentMetadataBytes + snapshotCredit());
    // Decoded metadata now holds only the current root; its separately owned pin remains charged.
    await path.quiesce();
    expect(path.residentMetadataBytes).toBe(parseCharge(harness.space.root?.length ?? 0));
    expect(metadata.grant?.allocated).toBe(path.residentMetadataBytes + snapshotCredit());
    await harness.close();
  }, 300_000);
});
