/**
 * Keyed FTS mutations committed after a checkpoint has walked `FtsMutations.pending` and before
 * `covered()` advances must receive a following entry while preserving the prior entry in case
 * the in-flight publication fails or crashes.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import { ParseBudgetError } from "../format/manifest-codec.js";
import {
  FTS_MUTATION_BASE_BYTES,
  FTS_MUTATION_COMMIT_BYTES,
  FTS_MUTATION_ENTRY_BYTES,
  FtsMutations,
} from "../write/fts-mutations.js";
import { probe } from "../write/crash-sweep.test-support.js";
import {
  Harness,
  INT,
  TEXT,
  autocommit,
  batch,
  column,
  ints,
  locators,
  powerLossImage,
  rowsOf,
  rules,
  tableInput,
  texts,
} from "../write/test-support.js";
import { ftsParts, openFtsHarness } from "./fts-transaction.test-support.js";

afterEach(() => {
  vi.restoreAllMocks();
});

function trackingBudget(cap = Number.POSITIVE_INFINITY) {
  let live = 0;
  let limit = cap;
  return {
    get live() {
      return live;
    },
    setLimit(next: number) {
      limit = next;
    },
    allocate(bytes: number) {
      if (live + bytes > limit) return false;
      live += bytes;
      return true;
    },
    free(bytes: number) {
      live -= bytes;
      expect(live).toBeGreaterThanOrEqual(0);
    },
  };
}

describe("FtsMutations checkpoint walk boundary", () => {
  it("disables hasActive after pending reads an entry, appends a following entry, and preserves the prior entry on failed publish", async () => {
    const budget = trackingBudget();
    const mutations = FtsMutations.create(budget);
    try {
      const src = () => [{ kind: "ftsMutation" as const, tableId: 1, schemaVersion: 1 }];

      // First commit on table 1.
      const c1 = await mutations.prepare(src);
      mutations.commit(c1, 4);
      await mutations.release(c1);
      expect(mutations.hasActive(1, 1)).toBe(true);
      expect(mutations.bytes).toBe(
        FTS_MUTATION_BASE_BYTES + FTS_MUTATION_COMMIT_BYTES + FTS_MUTATION_ENTRY_BYTES,
      );

      // Checkpoint reads table 1 @ LSN 4, before calling covered(4).
      const read1 = [];
      for await (const e of mutations.pending(0, 4)) read1.push(e);
      expect(read1).toEqual([{ tableId: 1, schemaVersion: 1, lsn: 4 }]);
      expect(mutations.hasActive(1, 1)).toBe(false);

      // A budget failure while preparing the following entry must keep the prior entry intact.
      budget.setLimit(budget.live + FTS_MUTATION_COMMIT_BYTES);
      await expect(mutations.prepare(src)).rejects.toBeInstanceOf(ParseBudgetError);
      budget.setLimit(Number.POSITIVE_INFINITY);
      expect(mutations.hasActive(1, 1)).toBe(false);

      // Second commit on table 1 appends a following entry without discarding LSN 4.
      const c2 = await mutations.prepare(src);
      mutations.commit(c2, 6);
      await mutations.release(c2);
      expect(mutations.hasActive(1, 1)).toBe(true);
      expect(mutations.bytes).toBe(
        FTS_MUTATION_BASE_BYTES + 2 * (FTS_MUTATION_COMMIT_BYTES + FTS_MUTATION_ENTRY_BYTES),
      );
      expect(mutations.keptBytes).toBe(2 * (FTS_MUTATION_COMMIT_BYTES + FTS_MUTATION_ENTRY_BYTES));

      // If publication failed (covered stays 0), a retry walk still sees BOTH LSN 4 and LSN 6.
      const retry = [];
      for await (const e of mutations.pending(0, 6)) retry.push(e);
      expect(retry).toEqual([
        { tableId: 1, schemaVersion: 1, lsn: 4 },
        { tableId: 1, schemaVersion: 1, lsn: 6 },
      ]);

      // Once checkpoint 1 covers LSN 4, reclaim frees only the prior entry and keeps LSN 6.
      mutations.covered(4);
      expect(mutations.keptBytes).toBe(FTS_MUTATION_COMMIT_BYTES + FTS_MUTATION_ENTRY_BYTES);
      await mutations.reclaim();
      expect(mutations.bytes).toBe(
        FTS_MUTATION_BASE_BYTES + FTS_MUTATION_COMMIT_BYTES + FTS_MUTATION_ENTRY_BYTES,
      );
      const after4 = [];
      for await (const e of mutations.pending(4, 6)) after4.push(e);
      expect(after4).toEqual([{ tableId: 1, schemaVersion: 1, lsn: 6 }]);

      // Once checkpoint 2 covers LSN 6, reclaim frees the following entry too.
      mutations.covered(6);
      await mutations.reclaim();
      expect(mutations.bytes).toBe(FTS_MUTATION_BASE_BYTES);
      expect(mutations.keptBytes).toBe(0);
    } finally {
      await mutations.close();
    }
    expect(budget.live).toBe(0);
  });

  it("records a keyed commit accepted after a concurrent flush's pending walk across strict and relaxed modes", async () => {
    for (const mode of ["strict", "relaxed"] as const) {
      const h = new Harness(mode, "sim", 16);
      const path = await openFtsHarness(h);
      const realPending = Object.getOwnPropertyDescriptor(FtsMutations.prototype, "pending")
        ?.value as FtsMutations["pending"];
      const realPrepare = Object.getOwnPropertyDescriptor(FtsMutations.prototype, "prepare")
        ?.value as FtsMutations["prepare"];
      const walks: string[] = [];
      let prepared = 0;
      let onWalk: (() => Promise<void>) | null = null;
      const pendingSpy = vi
        .spyOn(FtsMutations.prototype, "pending")
        .mockImplementation(async function* (
          this: FtsMutations,
          after: number,
          through: number,
          signal?: AbortSignal,
        ) {
          const names: string[] = [];
          for await (const e of realPending.call(this, after, through, signal)) {
            names.push(`t${String(e.tableId)}@${String(e.lsn)}`);
            yield e;
          }
          walks.push(`(${String(after)},${String(through)}]=${names.join("+") || "-"}`);
          if (names.length > 0 && onWalk !== null) {
            const fn = onWalk;
            onWalk = null;
            await fn();
          }
        });
      const prepareSpy = vi.spyOn(FtsMutations.prototype, "prepare").mockImplementation(function (
        this: FtsMutations,
        source: Parameters<FtsMutations["prepare"]>[0],
        signal?: AbortSignal,
      ) {
        prepared++;
        return realPrepare.call(this, source, signal);
      });
      try {
        let a = -1;
        let b = -1;
        await autocommit(path, async (s) => {
          a =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("a", [column("id", INT, false), column("body", TEXT)]),
              })
            ).id ?? -1;
          b =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("b", [column("id", INT, false), column("body", TEXT)]),
              })
            ).id ?? -1;
        });
        await autocommit(path, async (s) => {
          await s.table(a).insert(batch(ints([1, 2, 3]), texts(["a", "b", "c"])), null);
        });
        await path.recycleLog();
        walks.length = 0;

        const locs = await probe(path, a, path.catalog.table(a)?.primaryKey ?? 0, [1, 2, 3]);
        const del = async (loc: number) => {
          const tx = await path.begin();
          const s = tx.statement({ rules });
          await s.table(a).delete(batch(locators([loc], a)), null);
          await s.end();
          return tx;
        };

        const one = await (await del(locs[0] ?? -1)).commit(null);
        await one.durable;

        let lsn2 = -1;
        let usedPrepare = false;
        let commitDone: Promise<void> = Promise.resolve();
        onWalk = async () => {
          const beforePrepare = prepared;
          const p = (async () => {
            const tx2 = await del(locs[1] ?? -1);
            const receipt = await tx2.commit(null);
            lsn2 = receipt.lsn;
            usedPrepare = prepared > beforePrepare;
            await receipt.durable;
          })();
          commitDone = p;
          await p;
        };

        const fill = async (from: number) => {
          for (let part = 0; part < 2; part++) {
            await autocommit(path, async (s) => {
              const ids = Array.from({ length: 16 }, (_, i) => from + part * 16 + i);
              await s
                .table(b)
                .insert(batch(ints(ids), texts(ids.map((x) => `v${String(x)}`))), null);
            });
          }
        };

        await fill(1000);
        await path.quiesce();
        await commitDone;
        expect(lsn2, `${mode}: second delete committed`).toBeGreaterThan(one.lsn);
        expect(usedPrepare, `${mode}: second delete did not bypass prepare`).toBe(true);

        const cut = walks.length;
        await fill(2000);
        await path.recycleLog();

        const laterWalks = walks.slice(cut);
        expect(
          laterWalks.some((w) => w.includes(`t${String(a)}@${String(lsn2)}`)),
          `${mode}: later checkpoint walk recorded t${String(a)}@${String(lsn2)} (${JSON.stringify(walks)})`,
        ).toBe(true);

        const parts = await ftsParts(h);
        expect(
          parts.entries.some(
            (e) => e.kind === "keyed" && e.tableId === a && e.mutationEpoch === lsn2,
          ),
          `${mode}: persisted FTS journal names t${String(a)}@${String(lsn2)}`,
        ).toBe(true);
      } finally {
        pendingSpy.mockRestore();
        prepareSpy.mockRestore();
        await h.close();
      }
    }
  });

  it("survives power loss before and after checkpoint publication around a concurrent keyed commit", async () => {
    for (const crashPoint of ["before-publish", "after-first-publish"] as const) {
      const h = new Harness("strict", "sim", 16);
      const path = await openFtsHarness(h);
      const realPending = Object.getOwnPropertyDescriptor(FtsMutations.prototype, "pending")
        ?.value as FtsMutations["pending"];
      const realPublish = h.space.publish.bind(h.space);
      let a = -1;
      let b = -1;
      let lsn1 = -1;
      let lsn2 = -1;
      const crashed: { disk: ReturnType<typeof powerLossImage> | null } = { disk: null };
      let onWalk: (() => Promise<void>) | null = null;
      let captureOnPublish = false;

      const pendingSpy = vi
        .spyOn(FtsMutations.prototype, "pending")
        .mockImplementation(async function* (
          this: FtsMutations,
          after: number,
          through: number,
          signal?: AbortSignal,
        ) {
          let yielded = false;
          for await (const e of realPending.call(this, after, through, signal)) {
            yielded = true;
            yield e;
          }
          if (yielded && onWalk !== null) {
            const fn = onWalk;
            onWalk = null;
            await fn();
          }
        });
      const publishSpy = vi.spyOn(h.space, "publish").mockImplementation(async (...args) => {
        if (captureOnPublish && crashPoint === "before-publish" && crashed.disk === null) {
          crashed.disk = powerLossImage(h.disk);
        }
        const res = await realPublish(...args);
        if (captureOnPublish && crashPoint === "after-first-publish" && crashed.disk === null) {
          crashed.disk = powerLossImage(h.disk);
        }
        return res;
      });

      try {
        await autocommit(path, async (s) => {
          a =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("a", [column("id", INT, false), column("body", TEXT)]),
              })
            ).id ?? -1;
          b =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("b", [column("id", INT, false), column("body", TEXT)]),
              })
            ).id ?? -1;
        });
        await autocommit(path, async (s) => {
          await s.table(a).insert(batch(ints([1, 2, 3]), texts(["a", "b", "c"])), null);
        });
        await path.recycleLog();

        const locs = await probe(path, a, path.catalog.table(a)?.primaryKey ?? 0, [1, 2, 3]);
        const del = async (loc: number) => {
          const tx = await path.begin();
          const s = tx.statement({ rules });
          await s.table(a).delete(batch(locators([loc], a)), null);
          await s.end();
          return tx;
        };

        const r1 = await (await del(locs[0] ?? -1)).commit(null);
        await r1.durable;
        lsn1 = r1.lsn;

        onWalk = async () => {
          const r2 = await (await del(locs[1] ?? -1)).commit(null);
          await r2.durable;
          lsn2 = r2.lsn;
          captureOnPublish = true;
        };

        for (let part = 0; part < 2; part++) {
          await autocommit(path, async (s) => {
            const ids = Array.from({ length: 16 }, (_, i) => 1000 + part * 16 + i);
            await s.table(b).insert(batch(ints(ids), texts(ids.map((x) => `v${String(x)}`))), null);
          });
        }
        await path.quiesce();
        expect(lsn2).toBeGreaterThan(lsn1);
        expect(crashed.disk, `${crashPoint}: captured crash image`).not.toBeNull();
      } finally {
        pendingSpy.mockRestore();
        publishSpy.mockRestore();
        await h.close();
      }

      // Recover from the power-loss disk image and verify rows + FTS journal integrity.
      const recovered = new Harness("strict", "sim", 16, crashed.disk ?? undefined);
      const rPath = await openFtsHarness(recovered);
      try {
        const snap = rPath.pin();
        try {
          expect(await rowsOf(snap, a), `${crashPoint}: surviving row`).toEqual([[3, "c"]]);
        } finally {
          snap.release();
        }
        await rPath.recycleLog();
        await rPath.quiesce();
        const parts = await ftsParts(recovered);
        const keyedEpochs = parts.entries
          .filter((e) => e.kind === "keyed" && e.tableId === a)
          .map((e) => e.mutationEpoch);
        if (crashPoint === "before-publish") {
          // Neither commit was covered before the crash; WAL replay emits one uncovered entry.
          expect(
            keyedEpochs.some((epoch) => epoch >= lsn1),
            `${crashPoint}: recovered journal names table ${String(a)} (epochs=${JSON.stringify(keyedEpochs)})`,
          ).toBe(true);
        } else {
          // Checkpoint 1 covered lsn1 before the crash; the recovered follow-up checkpoint covers lsn2.
          expect(
            keyedEpochs,
            `${crashPoint}: recovered follow-up journal covers lsn2 (epochs=${JSON.stringify(keyedEpochs)})`,
          ).toContain(lsn2);
        }
      } finally {
        await recovered.close();
      }
    }
  });
});
