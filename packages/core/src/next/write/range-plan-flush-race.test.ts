/**
 * Regression tests for the `planIndexRange` concurrent multi-piece flush & staging race.
 *
 * Law (`write/range-plan.ts`):
 *   "Publication-wide minimum: planning references only the snapshot's existing metadata."
 *   For any pinned snapshot `view`, transitioning any memtable in `table.tableView.memtables`
 *   through live/frozen -> staged -> published -> dropDeltas (including multi-piece continuation
 *   splits and encoding-2 overflow keys) must NEVER increase `planRange`/`planProbe`'s
 *   `minimumBytes` (`after <= before`), and a query admitted before publication must execute
 *   without throwing `MemoryAdmissionError` when publication completes mid-execution.
 */
import { expect, it } from "vitest";
import { encodeEqualityKey } from "../keys/key-encoding.js";
import { Governor } from "../memory/governor.js";
import { StepLoans } from "../memory/step-loans.js";
import { need } from "./bytes.js";
import { readRows } from "./rows.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  rules,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

const ALL = { lower: null, upper: null };
const PAD_2K = "k".repeat(1994);
const key2k = (id: number): string => String(900_000 - id) + PAD_2K;
const encodeTextKey = (s: string): Uint8Array =>
  encodeEqualityKey([{ type: TEXT, value: new TextEncoder().encode(s) }]);

function deferred(): { promise: Promise<void>; resolve: () => void } {
  let resolve!: () => void;
  const promise = new Promise<void>((r) => {
    resolve = r;
  });
  return { promise, resolve };
}

it("planIndexRange.minimumBytes is monotonic across a multi-piece 2 KB inline flush", async () => {
  const entered = deferred();
  const gate = deferred();
  let gated = false;
  const h = new Harness("strict", "memory", 2048, undefined, {
    merges: { mode: "off" },
    beforeFlushPublish: async () => {
      if (!gated) {
        gated = true;
        entered.resolve();
        await gate.promise;
      }
    },
  });
  const path = await h.open();
  let pin: ReturnType<typeof path.pin> | undefined;
  try {
    let tableId = 0;
    await autocommit(path, async (s) => {
      tableId = need(
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("k", TEXT, false)], {
              unique: [{ name: "t_k", columns: [1] }],
            }),
          })
        ).id,
      );
    });
    const indexId = need(
      need(path.catalog.table(tableId)).indexes.find((i) => i.role !== "primary"),
    ).id;
    // Insert enough 2 KB keys in batches to freeze one memtable (~1,200 rows -> 2 pieces on flush).
    for (let from = 1; from <= 1400; from += 200) {
      const ids = Array.from({ length: 200 }, (_, k) => from + k);
      await autocommit(path, (s) =>
        s.table(tableId).insert(batch(ints(ids), texts(ids.map(key2k))), null),
      );
    }
    await entered.promise;

    pin = path.pin();
    const index = pin.index(tableId, indexId);
    const frozen = index.table.tableView.memtables.filter(
      (m) => m.state === "frozen" && m.published === null,
    );
    expect(frozen.length, "at least one frozen unpublished memtable").toBeGreaterThanOrEqual(1);

    const ascBefore = index.planRange(ALL, "asc");
    const descBefore = index.planRange(ALL, "desc");
    const probeBefore = index.planProbe(new Uint8Array(0));

    // Allow the background flush to publish while the snapshot remains pinned.
    gate.resolve();
    await path.quiesce();

    const publishedPieces = frozen.map((m) => m.published?.runs.get(indexId) ?? []);
    expect(
      publishedPieces.some((runs) => runs.length >= 2),
      "flushed memtable split into >= 2 continuation pieces",
    ).toBe(true);

    const ascAfter = index.planRange(ALL, "asc");
    const descAfter = index.planRange(ALL, "desc");
    const probeAfter = index.planProbe(new Uint8Array(0));

    expect(ascAfter.minimumBytes).toBeLessThanOrEqual(ascBefore.minimumBytes);
    expect(descAfter.minimumBytes).toBeLessThanOrEqual(descBefore.minimumBytes);
    expect(probeAfter.minimumBytes).toBeLessThanOrEqual(probeBefore.minimumBytes);

    // Pre-publication plans must open and scan to completion within their exact minimum grant.
    for (const plan of [ascBefore, descBefore]) {
      const gov = new Governor(plan.minimumBytes + 1024 * 1024);
      const grant = await gov.admit({
        label: "exact pre-flush multi-piece scan",
        minimumBytes: plan.minimumBytes,
        spillable: false,
      });
      const held = grant.held;
      const cursor = plan.open({ budget: grant, signal: new AbortController().signal });
      const out = new Float64Array(64);
      let seen = 0;
      try {
        for (;;) {
          const n = await cursor.next(out);
          if (n === 0) break;
          seen += n;
        }
        expect(seen).toBe(1400);
        expect(grant.held).toBe(held);
        expect(grant.loaned).toBe(0);
      } finally {
        cursor.close();
        expect(grant.allocated).toBe(0);
        grant.close();
        expect(gov.usedBytes).toBe(0);
      }
    }
  } finally {
    gate.resolve();
    pin?.release();
    await h.close();
  }
  expect(h.governor.usedBytes).toBe(0);
}, 60_000);

it("planIndexRange.minimumBytes is monotonic across a multi-piece encoding-2 overflow flush", async () => {
  const entered = deferred();
  const gate = deferred();
  let gated = false;
  const h = new Harness("strict", "memory", 2048, undefined, {
    merges: { mode: "off" },
    beforeFlushPublish: async () => {
      if (!gated) {
        gated = true;
        entered.resolve();
        await gate.promise;
      }
    },
  });
  const path = await h.open();
  let pin: ReturnType<typeof path.pin> | undefined;
  try {
    let tableId = 0;
    await autocommit(path, async (s) => {
      tableId = need(
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("m", [column("id", INT, false), column("k", TEXT, false)], {
              unique: [{ name: "m_k", columns: [1] }],
            }),
          })
        ).id,
      );
    });
    const indexId = need(
      need(path.catalog.table(tableId)).indexes.find((i) => i.role !== "primary"),
    ).id;
    // Mix 2 KB inline keys with > 2 KiB overflow keys (3 KB) so the delta encodes as encoding 2
    // AND splits into >= 2 continuation pieces on flush.
    const mixedKey = (id: number): string =>
      String(100_000 + id) + (id % 300 === 0 ? "w".repeat(3000) : PAD_2K);
    for (let from = 1; from <= 1400; from += 200) {
      const ids = Array.from({ length: 200 }, (_, k) => from + k);
      await autocommit(path, (s) =>
        s.table(tableId).insert(batch(ints(ids), texts(ids.map(mixedKey))), null),
      );
    }
    await entered.promise;

    pin = path.pin();
    const index = pin.index(tableId, indexId);
    const frozen = index.table.tableView.memtables.filter(
      (m) => m.state === "frozen" && m.published === null,
    );
    expect(frozen.length).toBeGreaterThanOrEqual(1);

    const ascBefore = index.planRange(ALL, "asc");
    const descBefore = index.planRange(ALL, "desc");

    gate.resolve();
    await path.quiesce();

    const publishedPieces = frozen.map((m) => m.published?.runs.get(indexId) ?? []);
    const multiOverflow = publishedPieces.find((runs) => runs.length >= 2);
    expect(multiOverflow, "flushed encoding-2 run split into >= 2 pieces").toBeDefined();
    expect(need(multiOverflow).every((r) => r.encoding === 2)).toBe(true);

    const ascAfter = index.planRange(ALL, "asc");
    const descAfter = index.planRange(ALL, "desc");
    expect(ascAfter.minimumBytes).toBeLessThanOrEqual(ascBefore.minimumBytes);
    expect(descAfter.minimumBytes).toBeLessThanOrEqual(descBefore.minimumBytes);

    for (const plan of [ascBefore, descBefore]) {
      const gov = new Governor(plan.minimumBytes + 1024 * 1024);
      const grant = await gov.admit({
        label: "exact pre-flush encoding-2 multi-piece scan",
        minimumBytes: plan.minimumBytes,
        spillable: false,
      });
      const held = grant.held;
      const cursor = plan.open({ budget: grant, signal: new AbortController().signal });
      const out = new Float64Array(64);
      let seen = 0;
      try {
        for (;;) {
          const n = await cursor.next(out);
          if (n === 0) break;
          seen += n;
        }
        expect(seen).toBe(1400);
        expect(grant.held).toBe(held);
        expect(grant.loaned).toBe(0);
      } finally {
        cursor.close();
        expect(grant.allocated).toBe(0);
        grant.close();
        expect(gov.usedBytes).toBe(0);
      }
    }
  } finally {
    gate.resolve();
    pin?.release();
    await h.close();
  }
  expect(h.governor.usedBytes).toBe(0);
}, 60_000);

it("planIndexRange.minimumBytes is monotonic across multi-piece staging and subsequent publication", async () => {
  const h = new Harness("strict", "memory", 2048, undefined, { merges: { mode: "off" } });
  const path = await h.open();
  let pin: ReturnType<typeof path.pin> | undefined;
  try {
    let tableId = 0;
    await autocommit(path, async (s) => {
      tableId = need(
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("s", [column("id", INT, false), column("k", TEXT, false)], {
              unique: [{ name: "s_k", columns: [1] }],
            }),
          })
        ).id,
      );
    });
    const indexId = need(
      need(path.catalog.table(tableId)).indexes.find((i) => i.role !== "primary"),
    ).id;
    // Seed one committed row so a tombstone can leave a residual delta beside staged runs.
    await autocommit(path, (s) =>
      s.table(tableId).insert(batch(ints([1]), texts([key2k(1)])), null),
    );
    await path.recycleLog();
    await path.quiesce();

    const tx = await path.begin();
    const insertRange = async (from: number, to: number) => {
      const st = tx.statement({ rules });
      for (let at = from; at <= to; at += 200) {
        const ids = Array.from({ length: Math.min(200, to - at + 1) }, (_, k) => at + k);
        await st.table(tableId).insert(batch(ints(ids), texts(ids.map(key2k))), null);
      }
      await st.end();
    };
    // Fill until the first pending memtable freezes (before staging runs).
    await insertRange(1001, 2400);
    expect(path.maintenance.stages, "not staged yet").toBe(0);

    pin = path.pin();
    const index = pin.index(tableId, indexId);
    const pendingFrozen = index.table.tableView.memtables.filter(
      (m) => m.state === "frozen" && m.staged === null && m.published === null,
    );
    expect(pendingFrozen.length, "frozen memtable awaiting staging").toBeGreaterThanOrEqual(1);

    const beforeStageAsc = index.planRange(ALL, "asc").minimumBytes;
    const beforeStageDesc = index.planRange(ALL, "desc").minimumBytes;

    // Insert in small batches and stop as soon as the frozen memtable stages into >= 2 pieces
    // (while the tail memtable remains live, isolating the frozen -> staged transition).
    for (let at = 2401; at <= 5200 && path.maintenance.stages === 0; at += 200) {
      await insertRange(at, Math.min(5200, at + 199));
    }
    expect(path.maintenance.stages, "transaction staged").toBeGreaterThan(0);
    expect(
      pendingFrozen.some((m) => (m.staged?.runs.get(indexId)?.length ?? 0) >= 2),
      "staged memtable split into >= 2 continuation pieces",
    ).toBe(true);

    const afterStageAsc = index.planRange(ALL, "asc").minimumBytes;
    const afterStageDesc = index.planRange(ALL, "desc").minimumBytes;
    expect(afterStageAsc).toBeLessThanOrEqual(beforeStageAsc);
    expect(afterStageDesc).toBeLessThanOrEqual(beforeStageDesc);

    const receipt = await tx.commit(null);
    await receipt.durable;
    await path.quiesce();

    expect(
      pendingFrozen.some((m) => m.published !== null),
      "staged memtable folded/published while snapshot stayed pinned",
    ).toBe(true);

    const afterPublishAsc = index.planRange(ALL, "asc").minimumBytes;
    const afterPublishDesc = index.planRange(ALL, "desc").minimumBytes;
    expect(afterPublishAsc).toBeLessThanOrEqual(afterStageAsc);
    expect(afterPublishDesc).toBeLessThanOrEqual(afterStageDesc);
  } finally {
    pin?.release();
    await h.close();
  }
  expect(h.governor.usedBytes).toBe(0);
}, 60_000);

it("admitted StepLoans point probe and range scan survive a mid-admission multi-piece flush without MemoryAdmissionError", async () => {
  const entered = deferred();
  const releaseFlush = deferred();
  let gated = false;
  const h = new Harness("strict", "memory", 2048, undefined, {
    merges: { mode: "off" },
    beforeFlushPublish: async () => {
      if (!gated) {
        gated = true;
        entered.resolve();
        await releaseFlush.promise;
      }
    },
  });
  const path = await h.open();
  let pin: ReturnType<typeof path.pin> | undefined;
  try {
    let tableId = 0;
    await autocommit(path, async (s) => {
      tableId = need(
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("k", TEXT, false)], {
              unique: [{ name: "t_k", columns: [1] }],
            }),
          })
        ).id,
      );
    });
    const indexId = need(
      need(path.catalog.table(tableId)).indexes.find((i) => i.role !== "primary"),
    ).id;
    for (let from = 1; from <= 1400; from += 200) {
      const ids = Array.from({ length: 200 }, (_, k) => from + k);
      await autocommit(path, (s) =>
        s.table(tableId).insert(batch(ints(ids), texts(ids.map(key2k))), null),
      );
    }
    await entered.promise;

    // 1. Admission phase (mirrors exec/plan.ts cursorMinimum): pin snapshot and admit exact
    //    pre-flush minimumBytes while the frozen memtable is still unpublished.
    pin = path.pin();
    const index = pin.index(tableId, indexId);
    const table = pin.internalTable(tableId);
    const frozen = table.tableView.memtables.filter(
      (m) => m.state === "frozen" && m.published === null,
    );
    expect(frozen.length).toBeGreaterThanOrEqual(1);

    const admittedMinimum = index.planProbe(new Uint8Array(0)).minimumBytes;
    const gov = new Governor(admittedMinimum + 1024 * 1024);
    const grant = await gov.admit({
      label: "query#1/keyLookup#1/minimum",
      minimumBytes: admittedMinimum,
      spillable: false,
    });
    const loans = new StepLoans(grant, admittedMinimum, "query#1/keyLookup#1/progress");

    try {
      // 2. Concurrent background flush completes between admission and cursor open, publishing
      //    >= 2 continuation pieces on the pinned snapshot.
      releaseFlush.resolve();
      await path.quiesce();
      expect(
        frozen.some((m) => (m.published?.runs.get(indexId)?.length ?? 0) >= 2),
        "multi-piece run published between admission and cursor open",
      ).toBe(true);

      // 3. Execution phase (mirrors exec/index-access.ts runIndexAccess): re-evaluate planProbe
      //    and planRange, borrow from StepLoans (throws MemoryAdmissionError if minimumBytes grew),
      //    and verify exact results.
      const targetKey = encodeTextKey(key2k(700));
      const probePlan = index.planProbe(targetKey);
      const probeLoan = await loans.borrow(probePlan.minimumBytes);
      const probeCursor = probePlan.open({
        budget: grant,
        signal: new AbortController().signal,
      });
      const out = new Float64Array(8);
      try {
        const count = await probeCursor.next(out);
        expect(count).toBe(1);
        expect(await probeCursor.next(out)).toBe(0);
        const rows = await readRows(table, [table.rowId(need(out[0]))]);
        const idVec = need(rows[0]);
        if (idVec.data.layout !== "i32") throw new Error("expected i32 id column");
        expect(idVec.data.values[0]).toBe(700);
      } finally {
        probeCursor.close();
        probeLoan.repay();
      }

      const rangeKey = encodeTextKey(key2k(1000));
      const rangePlan = index.planRange(
        { lower: { kind: "atLeast", key: rangeKey }, upper: null },
        "asc",
      );
      const rangeLoan = await loans.borrow(rangePlan.minimumBytes);
      const rangeCursor = rangePlan.open({
        budget: grant,
        signal: new AbortController().signal,
      });
      const rangeOut = new Float64Array(5);
      try {
        const count = await rangeCursor.next(rangeOut);
        expect(count).toBe(5);
        const rowIds = Array.from(rangeOut.subarray(0, count), (loc) => table.rowId(loc));
        const rows = await readRows(table, rowIds);
        const idVec = need(rows[0]);
        if (idVec.data.layout !== "i32") throw new Error("expected i32 id column");
        expect(Array.from(idVec.data.values.subarray(0, count))).toEqual([
          1000, 999, 998, 997, 996,
        ]);
      } finally {
        rangeCursor.close();
        rangeLoan.repay();
      }
    } finally {
      loans.close();
      expect(grant.allocated).toBe(0);
      grant.close();
      expect(gov.usedBytes).toBe(0);
    }
  } finally {
    releaseFlush.resolve();
    pin?.release();
    await h.close();
  }
  expect(h.governor.usedBytes).toBe(0);
}, 60_000);

it("live-memtable secondary index stays tight and monotonic across 25,000 concurrent inserts", async () => {
  // Regression for R1 B1 & B2: on an INT secondary index with a live memtable, concurrent inserts
  // (and tombstones/updates) must never grow `planRange().minimumBytes` on a pinned snapshot, and
  // the minimum must stay tight (no multi-megabyte slot bloat).
  const h = new Harness("strict", "memory");
  const path = await h.open();
  let pin: ReturnType<typeof path.pin> | undefined;
  try {
    let tableId = 0;
    await autocommit(path, async (s) => {
      tableId = need(
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("live_int", [column("id", INT, false), column("v", INT, false)], {
              unique: [{ name: "live_int_v", columns: [1] }],
            }),
          })
        ).id,
      );
    });
    const indexId = need(
      need(path.catalog.table(tableId)).indexes.find((i) => i.role !== "primary"),
    ).id;
    await autocommit(path, (s) =>
      s
        .table(tableId)
        .insert(
          batch(
            ints(Array.from({ length: 10 }, (_, k) => k + 1)),
            ints(Array.from({ length: 10 }, (_, k) => k + 100)),
          ),
          null,
        ),
    );

    pin = path.pin();
    const index = pin.index(tableId, indexId);
    const before = index.planRange(ALL, "asc").minimumBytes;
    // Publication-wide minimum must stay at main's ~2.4 MiB envelope (no multi-megabyte slot bloat).
    expect(before).toBeLessThan(2_600_000);

    const gov = new Governor(Math.max(before * 2, 2 << 20));
    const grant = await gov.admit({
      label: "live-memtable exact admission",
      minimumBytes: before,
      spillable: false,
    });
    const loans = new StepLoans(grant, before, "query#live/keyLookup#1/progress");
    try {
      // Insert 25,000 more rows from concurrent autocommits while the snapshot remains pinned.
      for (let at = 11; at <= 25_010; at += 2500) {
        const count = Math.min(2500, 25_010 - at + 1);
        const ids = Array.from({ length: count }, (_, k) => at + k);
        await autocommit(path, (s) =>
          s.table(tableId).insert(batch(ints(ids), ints(ids.map((id) => id + 100))), null),
        );
      }

      const afterPlan = index.planRange(ALL, "asc");
      expect(afterPlan.minimumBytes).toBeLessThanOrEqual(before);
      const loan = await loans.borrow(afterPlan.minimumBytes);
      const cursor = afterPlan.open({ budget: grant, signal: new AbortController().signal });
      const out = new Float64Array(32);
      let seen = 0;
      try {
        for (;;) {
          const n = await cursor.next(out);
          if (n === 0) break;
          seen += n;
        }
        expect(seen).toBe(10);
      } finally {
        cursor.close();
        loan.repay();
      }
    } finally {
      loans.close();
      expect(grant.allocated).toBe(0);
      grant.close();
      expect(gov.usedBytes).toBe(0);
    }
  } finally {
    pin?.release();
    await h.close();
  }
  expect(h.governor.usedBytes).toBe(0);
}, 60_000);

it("statement view stays monotonic from live -> frozen -> multi-piece wide-overflow staging and scans across pieces", async () => {
  // Regression for R2 statement-view blocker: statement 1 inserts rows into an uncommitted live
  // memtable, statement 2 admits on its statement view while live, then statement 2's own writes
  // push that memtable through frozen -> multi-piece encoding-2 staging. Both `asc` and `desc`
  // plans must stay monotonic (`staged <= frozen <= live`), borrow from StepLoans without
  // MemoryAdmissionError, and scan all visible rows in exact key order across continuation pieces.
  const h = new Harness("strict", "memory", 2048, undefined, { merges: { mode: "off" } });
  const path = await h.open();
  try {
    let tableId = 0;
    await autocommit(path, async (s) => {
      tableId = need(
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("sw", [column("id", INT, false), column("k", TEXT, false)], {
              unique: [{ name: "sw_k", columns: [1] }],
            }),
          })
        ).id,
      );
    });
    const indexId = need(
      need(path.catalog.table(tableId)).indexes.find((i) => i.role !== "primary"),
    ).id;
    const wideKey = (id: number): string =>
      `${String(id).padStart(6, "0")}_${id % 250 === 0 ? "\u0800".repeat(12_700) : PAD_2K}`;

    const tx = await path.begin();
    // Statement 1: seed 600 rows (live uncommitted memtable with wide overflow keys).
    const st1 = tx.statement({ rules });
    for (let at = 1; at <= 600; at += 100) {
      const ids = Array.from({ length: 100 }, (_, k) => at + k);
      await st1.table(tableId).insert(batch(ints(ids), texts(ids.map(wideKey))), null);
    }
    await st1.end();

    // Statement 2: plan on its statement view while the first memtable is still live.
    const st2 = tx.statement({ rules });
    const index = st2.view.index(tableId, indexId);
    const table = st2.view.internalTable(tableId);
    const firstMem = need(table.tableView.memtables[0]);
    expect(firstMem.state).toBe("live");
    expect(firstMem.staged).toBeNull();

    const liveAsc = index.planRange(ALL, "asc");
    const liveDesc = index.planRange(ALL, "desc");
    const gov = new Governor(Math.max(liveAsc.minimumBytes, liveDesc.minimumBytes) * 2);
    const grant = await gov.admit({
      label: "statement-view live admission",
      minimumBytes: Math.max(liveAsc.minimumBytes, liveDesc.minimumBytes),
      spillable: false,
    });
    const loans = new StepLoans(
      grant,
      Math.max(liveAsc.minimumBytes, liveDesc.minimumBytes),
      "query#stmt/keyLookup#1/progress",
    );
    try {
      // Insert within statement 2 until the first memtable freezes (before staging).
      let nextId = 601;
      while (firstMem.state === "live" && nextId <= 3000) {
        const ids = Array.from({ length: 100 }, (_, k) => nextId + k);
        await st2.table(tableId).insert(batch(ints(ids), texts(ids.map(wideKey))), null);
        nextId += 100;
      }
      expect(firstMem.state).toBe("frozen");
      expect(firstMem.staged).toBeNull();

      const frozenAsc = index.planRange(ALL, "asc").minimumBytes;
      const frozenDesc = index.planRange(ALL, "desc").minimumBytes;
      expect(frozenAsc).toBeLessThanOrEqual(liveAsc.minimumBytes);
      expect(frozenDesc).toBeLessThanOrEqual(liveDesc.minimumBytes);

      // Keep inserting within statement 2 until the first memtable stages into >= 2 encoding-2 pieces.
      while (firstMem.staged === null && nextId <= 6000) {
        const ids = Array.from({ length: 100 }, (_, k) => nextId + k);
        await st2.table(tableId).insert(batch(ints(ids), texts(ids.map(wideKey))), null);
        nextId += 100;
      }
      const stagedRuns = firstMem.staged?.runs.get(indexId) ?? [];
      expect(stagedRuns.length, "staged memtable split into >= 2 pieces").toBeGreaterThanOrEqual(2);
      expect(stagedRuns.every((r) => r.encoding === 2)).toBe(true);

      const stagedAscPlan = index.planRange(ALL, "asc");
      const stagedDescPlan = index.planRange(ALL, "desc");
      expect(stagedAscPlan.minimumBytes).toBeLessThanOrEqual(frozenAsc);
      expect(stagedDescPlan.minimumBytes).toBeLessThanOrEqual(frozenDesc);

      // Borrow from StepLoans admitted while live and scan BOTH asc and desc across all staged pieces.
      for (const [direction, plan] of [
        ["asc", stagedAscPlan],
        ["desc", stagedDescPlan],
      ] as const) {
        const loan = await loans.borrow(plan.minimumBytes);
        const cursor = plan.open({ budget: grant, signal: new AbortController().signal });
        const out = new Float64Array(64);
        const seenIds: number[] = [];
        try {
          for (;;) {
            const n = await cursor.next(out);
            if (n === 0) break;
            const rowIds = Array.from(out.subarray(0, n), (loc) => table.rowId(loc));
            const rows = await readRows(table, rowIds);
            const idVec = need(rows[0]);
            if (idVec.data.layout !== "i32") throw new Error("expected i32 id column");
            for (let i = 0; i < n; i++) seenIds.push(need(idVec.data.values[i]));
          }
          expect(seenIds).toHaveLength(600);
          const expected = Array.from({ length: 600 }, (_, i) =>
            direction === "asc" ? i + 1 : 600 - i,
          );
          expect(seenIds).toEqual(expected);
          expect(grant.loaned).toBe(0);
        } finally {
          cursor.close();
          loan.repay();
        }
      }
      await st2.end();
    } finally {
      loans.close();
      expect(grant.allocated).toBe(0);
      grant.close();
      expect(gov.usedBytes).toBe(0);
    }

    // Statement 3: delete the boundary rows of piece 0 / piece 1 (residual delta tombstones beside
    // the staged encoding-2 continuation chain) and verify asc, desc, and skip omit deleted rows.
    const piece0Count = need(firstMem.staged?.runs.get(indexId)?.[0]).entryCount;
    const boundaryIds = new Set([1, piece0Count, piece0Count + 1, 600]);
    const st3 = tx.statement({ rules });
    const st3Table = st3.view.internalTable(tableId);
    const delCursor = st3.view.index(tableId, indexId).range(ALL, "asc");
    const delOut = new Float64Array(64);
    const toDelete: number[] = [];
    try {
      for (;;) {
        const n = await delCursor.next(delOut);
        if (n === 0) break;
        const rowIds = Array.from(delOut.subarray(0, n), (loc) => st3Table.rowId(loc));
        const rows = await readRows(st3Table, rowIds);
        const idVec = need(rows[0]);
        if (idVec.data.layout !== "i32") throw new Error("expected i32 id column");
        for (let i = 0; i < n; i++) {
          if (boundaryIds.has(need(idVec.data.values[i]))) toDelete.push(need(delOut[i]));
        }
      }
    } finally {
      delCursor.close();
    }
    expect(toDelete).toHaveLength(boundaryIds.size);
    await st3.table(tableId).delete(batch(locators(toDelete, tableId)), null);
    await st3.end();

    const st4 = tx.statement({ rules });
    const st4Index = st4.view.index(tableId, indexId);
    const st4Table = st4.view.internalTable(tableId);
    for (const direction of ["asc", "desc"] as const) {
      const c = st4Index.range(ALL, direction);
      const buf = new Float64Array(128);
      const ids: number[] = [];
      try {
        for (;;) {
          const n = await c.next(buf);
          if (n === 0) break;
          const rowIds = Array.from(buf.subarray(0, n), (loc) => st4Table.rowId(loc));
          const rows = await readRows(st4Table, rowIds);
          const idVec = need(rows[0]);
          if (idVec.data.layout !== "i32") throw new Error("expected i32 id column");
          for (let i = 0; i < n; i++) ids.push(need(idVec.data.values[i]));
        }
      } finally {
        c.close();
      }
      for (const removed of boundaryIds) expect(ids).not.toContain(removed);
      // Verify strict sorted order across continuation pieces and residual tombstones.
      for (let i = 1; i < ids.length; i++) {
        if (direction === "asc") expect(need(ids[i])).toBeGreaterThan(need(ids[i - 1]));
        else expect(need(ids[i])).toBeLessThan(need(ids[i - 1]));
      }
      expect(ids.length).toBeGreaterThan(piece0Count);

      // Verify skip() across continuation pieces matches next() exactly.
      const skipCount = piece0Count + 5;
      const sc = st4Index.range(ALL, direction);
      try {
        expect(await sc.skip(skipCount)).toBe(skipCount);
        const after = new Float64Array(1);
        expect(await sc.next(after)).toBe(1);
        const rows = await readRows(st4Table, [st4Table.rowId(need(after[0]))]);
        const idVec = need(rows[0]);
        if (idVec.data.layout !== "i32") throw new Error("expected i32 id column");
        expect(idVec.data.values[0]).toBe(ids[skipCount]);
      } finally {
        sc.close();
      }
    }
    await st4.end();
    tx.rollback();
  } finally {
    await h.close();
  }
  expect(h.governor.usedBytes).toBe(0);
}, 60_000);
