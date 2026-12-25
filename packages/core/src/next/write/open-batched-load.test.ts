/**
 * Multi-table open batches `groupIndex`, `statistics`, and `groupPage` reads through `space.read`
 * so opening a database with dozens or hundreds of tables takes a handful of storage reads
 * instead of 3 × N sequential single-blob reads, while preserving single-blob fallback on
 * `ReadDeniedError` and exact charge rollback on corruption.
 */
import { afterAll, describe, expect, it } from "vitest";
import { BATCHED_LOAD_REACH, createReach } from "../../testing/reach.js";
import {
  decodeCatalogPage,
  decodeCatalogRoot,
  encodeCatalogPage,
} from "../format/catalog-pages.js";
import { ManifestCorruptionError } from "../format/manifest-codec.js";
import { ReadDeniedError } from "../storage/extents.js";
import { need, UNCHARGED } from "./bytes.js";
import { decodeCatalogStream, encodeCatalogStream } from "./catalog-stream.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rowsOf,
  tableInput,
  watchGrants,
} from "./test-support.js";

const reach = createReach("batched table load", BATCHED_LOAD_REACH);

describe("batched multi-table metadata load on open", () => {
  afterAll(() => {
    reach.assertReached();
  });

  it("loads 80 flushed tables in a handful of batched space.read calls and preserves every table", async () => {
    reach.beginHistory();
    const harness = new Harness("relaxed", "sim", 8);
    const rowGrants: Array<{ allocated: number }> = [];
    watchGrants(harness.governor, (grant) => {
      if (grant.label === "write path") rowGrants.push(grant);
    });
    let path = await harness.open();
    const emptyOpenRowAllocated = need(rowGrants.at(-1)).allocated;
    const tableIds: number[] = [];
    await autocommit(path, async (s) => {
      for (let i = 0; i < 80; i++) {
        const id = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(`t_${String(i)}`, [column("id", INT, false), column("v", INT)]),
            })
          ).id,
        );
        tableIds.push(id);
        await s.table(id).insert(batch(ints([1, 2]), ints([i * 10 + 1, i * 10 + 2])), null);
      }
    });
    await path.compact();
    await path.quiesce();

    let spaceReadCalls = 0;
    let maxBatchRefs = 0;
    const grantsBeforeReopen = rowGrants.length;
    harness.onSpace = (space) => {
      const origRead = space.read.bind(space);
      space.read = (refs, options) => {
        spaceReadCalls += 1;
        if (refs.length > maxBatchRefs) maxBatchRefs = refs.length;
        return origRead(refs, options);
      };
    };
    try {
      path = await harness.reopen();
    } finally {
      harness.onSpace = null;
    }

    // Without batching, 80 tables require 240+ sequential space.read calls (groupIndex + groupPage
    // + statistics per table). Batched loading completes in <= 12 space.read calls with wide batches.
    expect(spaceReadCalls).toBeLessThanOrEqual(12);
    expect(maxBatchRefs).toBeGreaterThanOrEqual(80);
    // Every temporary group-index decode charge on the row grant must be freed before open returns
    // (kills leaking `parsed.charge` on open).
    expect(rowGrants.length).toBeGreaterThan(grantsBeforeReopen);
    expect(rowGrants.at(-1)?.allocated).toBe(emptyOpenRowAllocated);
    reach.reach("multi-table open batched space reads");

    // Verify every table's rows loaded accurately.
    const view = path.pin();
    try {
      for (let i = 0; i < tableIds.length; i++) {
        const t = need(tableIds[i]);
        const rows = await rowsOf(view, t);
        expect(rows).toEqual([
          [1, i * 10 + 1],
          [2, i * 10 + 2],
        ]);
      }
    } finally {
      view.release();
    }
    await harness.space.audit();
    await harness.close();
  }, 60_000);

  it("falls back to single-blob reads when a multi-blob batch is denied with ReadDeniedError", async () => {
    reach.beginHistory();
    const harness = new Harness("relaxed", "sim", 8);
    let path = await harness.open();
    const tableIds: number[] = [];
    await autocommit(path, async (s) => {
      for (let i = 0; i < 6; i++) {
        const id = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(`fb_${String(i)}`, [column("id", INT, false), column("v", INT)]),
            })
          ).id,
        );
        tableIds.push(id);
        await s.table(id).insert(batch(ints([1]), ints([i])), null);
      }
    });
    await path.compact();
    await path.quiesce();

    // Inject ReadDeniedError on every multi-blob read (> 1 ref) during reopen.
    let multiDenied = 0;
    harness.onSpace = (space) => {
      const origRead = space.read.bind(space);
      space.read = (refs, options) => {
        if (refs.length > 1) {
          multiDenied += 1;
          return Promise.reject(new ReadDeniedError(1024));
        }
        return origRead(refs, options);
      };
    };
    try {
      path = await harness.reopen();
    } finally {
      harness.onSpace = null;
    }

    expect(multiDenied).toBeGreaterThan(0);
    reach.reach("batch ReadDeniedError fell back to single-blob reads");
    const view = path.pin();
    try {
      for (let i = 0; i < tableIds.length; i++) {
        expect(await rowsOf(view, need(tableIds[i]))).toEqual([[1, i]]);
      }
    } finally {
      view.release();
    }
    await harness.close();
  }, 30_000);

  it("rolls back uncommitted chunk metadata charges if a later table's statistics blob is corrupt", async () => {
    reach.beginHistory();
    const harness = new Harness("relaxed", "sim", 8);
    const path = await harness.open();
    await autocommit(path, async (s) => {
      for (let i = 0; i < 4; i++) {
        const id = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(`cor_${String(i)}`, [column("id", INT, false), column("v", INT)]),
            })
          ).id,
        );
        await s.table(id).insert(batch(ints([1]), ints([i])), null);
      }
    });
    await path.compact();
    await path.quiesce();
    const root = path.state().root;
    const victimStats = need(root.tables[2]?.statistics);

    // Corrupt table #2's statistics payload in-flight to trigger ManifestCorruptionError mid-chunk.
    harness.onSpace = (space) => {
      const origRead = space.read.bind(space);
      space.read = async (refs, options) => {
        const lease = await origRead(refs, options);
        const hit = refs.findIndex(
          (r) =>
            r.extent.offset === victimStats.extent.offset &&
            r.offset === victimStats.offset &&
            r.length === victimStats.length,
        );
        if (hit >= 0) {
          const bytes = [...lease.bytes];
          bytes[hit] = new Uint8Array(4); // malformed statistics blob
          return { bytes, release: () => lease.release() };
        }
        return lease;
      };
    };
    const allocatedAtClose: Array<{ label: string; allocated: number }> = [];
    watchGrants(harness.governor, (grant) => {
      const origClose = grant.close.bind(grant);
      grant.close = () => {
        allocatedAtClose.push({ label: grant.label, allocated: grant.allocated });
        origClose();
      };
    });
    try {
      await expect(harness.reopen()).rejects.toThrow(ManifestCorruptionError);
      expect(harness.governor.usedBytes).toBe(0);
      for (const entry of allocatedAtClose) {
        if (entry.label === "write path" || entry.label === "write path metadata")
          expect(entry.allocated, `${entry.label} leaked before grant close`).toBe(0);
      }
      reach.reach("corrupted statistics mid-chunk rolled back metadata charges");
    } finally {
      harness.onSpace = null;
    }
    // After removing the fault, reopening still succeeds cleanly with zero leaked lock/charges.
    const clean = await harness.open();
    await clean.quiesce();
    await harness.close();
  }, 30_000);

  it("refuses a table whose checkpoint schemaVersion disagrees with the catalog during batched open", async () => {
    reach.beginHistory();
    const harness = new Harness("relaxed", "sim", 8);
    const path = await harness.open();
    await autocommit(path, async (s) => {
      for (let i = 0; i < 4; i++) {
        const id = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(`sv_${String(i)}`, [column("id", INT, false), column("v", INT)]),
            })
          ).id,
        );
        await s.table(id).insert(batch(ints([1]), ints([i])), null);
      }
    });
    await path.compact();
    await path.quiesce();
    const root = path.state().root;
    // Locate the first catalog leaf page from the durable catalog root.
    const rootLease = await harness.space.read([root.catalog], { budget: UNCHARGED });
    let catalogPageRef;
    try {
      const catRoot = decodeCatalogRoot(need(rootLease.bytes[0]), UNCHARGED).value;
      expect(catRoot.depth).toBe(0);
      catalogPageRef = need(catRoot.children[0]).ref;
    } finally {
      rootLease.release();
    }

    // Mutate table #2's schemaVersion in the catalog leaf page payload on reopen so batched open
    // sees a mismatch against TableRoot.schemaVersion.
    harness.onSpace = (space) => {
      const origRead = space.read.bind(space);
      space.read = async (refs, options) => {
        const lease = await origRead(refs, options);
        const hit = refs.findIndex(
          (r) =>
            r.extent.offset === catalogPageRef.extent.offset &&
            r.offset === catalogPageRef.offset &&
            r.length === catalogPageRef.length,
        );
        if (hit >= 0) {
          const page = decodeCatalogPage(need(lease.bytes[hit]), UNCHARGED).value;
          const decoded = decodeCatalogStream(page.data);
          const mutatedData = encodeCatalogStream({
            ...decoded,
            tables: decoded.tables.map((tb, idx) =>
              idx === 2 ? { ...tb, schemaVersion: tb.schemaVersion + 1 } : tb,
            ),
          });
          const bytes = [...lease.bytes];
          bytes[hit] = encodeCatalogPage({ ...page, data: mutatedData });
          return { bytes, release: () => lease.release() };
        }
        return lease;
      };
    };
    try {
      await expect(harness.reopen()).rejects.toThrow(
        "Table replay schema disagrees with checkpoint catalog",
      );
      reach.reach("batched open refused table schemaVersion mismatch");
    } finally {
      harness.onSpace = null;
    }
    const clean = await harness.open();
    await clean.quiesce();
    await harness.close();
  }, 30_000);
});
