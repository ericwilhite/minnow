/** Native write steps keep their minimum while another admitted execution retains its credit. */
import fc from "fast-check";
import { expect, it } from "vitest";
import { Governor, type Grant } from "../memory/governor.js";
import { seedsFor } from "../../testing/seeds.js";
import { WriteCredits } from "./credits.js";
import {
  createReach,
  WRITE_CREDIT_STATES,
  WRITE_MERGE_RETIREMENT_REACH,
} from "../../testing/reach.js";
import { yieldTask } from "../task.js";
const reach = createReach("native write minimum", WRITE_CREDIT_STATES);

const KiB = 1024;
const minimum = {
  rows: 64 * KiB,
  metadata: 64 * KiB,
  commits: 64 * KiB,
  merge: 64 * KiB,
};

for (const seed of seedsFor("next-write-merge-retirement", [0xb617, 0xb618]))
  it(`retires oversized completed merge credit before queued readers ${String(seed)}`, async () => {
    const seen = createReach("native merge retirement", WRITE_MERGE_RETIREMENT_REACH);
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 1, max: 128 }), async (units) => {
        seen.beginHistory();
        const governor = new Governor(4 * 1024 * KiB),
          credits = await WriteCredits.open(governor, minimum);
        const extra = units * 4 * KiB,
          stop = new AbortController();
        let reader: Grant | undefined, pending: Promise<Grant> | undefined;
        try {
          const active = await credits.acquireMerge("completed merge", minimum.merge + extra);
          const bytes = active.held;
          expect(active.allocate(bytes)).toBe(true);
          const working = new Uint8Array(bytes).fill(7);
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          let admitted = false;
          pending = governor.admit({
            label: "waiting complete reader",
            minimumBytes: free + extra / 2,
            spillable: false,
            signal: stop.signal,
          });
          void pending.then(
            (g) => {
              reader = g;
              admitted = true;
            },
            () => undefined,
          );
          await yieldTask();
          expect(admitted).toBe(false);
          expect(working[0]).toBe(7);
          seen.reach("queued reader");
          active.free(bytes);
          credits.releaseMerge(active);
          expect(credits.merge.held, "finished merge may retain only the native base minimum").toBe(
            minimum.merge,
          );
          reader = await pending;
          expect(reader.allocate(reader.held)).toBe(true);
          const retained = new Uint8Array(reader.allocated).fill(9);
          seen.reach("dynamic working credit retired");
          await credits.prepareMetadata(minimum.metadata + extra / 4);
          expect(retained[0]).toBe(9);
          seen.reach("metadata while reader retained");
        } finally {
          stop.abort(new Error("merge retirement history ended"));
          await Promise.allSettled(pending ? [pending] : []);
          if (reader) {
            reader.free(reader.allocated);
            reader.close();
          }
          credits.close();
        }
        expect(governor.usedBytes).toBe(0);
        seen.reach("all credit returned");
      }),
      { seed, numRuns: 12 },
    );
    seen.assertReached();
  });
for (const seed of seedsFor("next-write-native-credit", [0xb3c1]))
  it(`funds native steps and returns each holding once (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 1, max: 16 * KiB }), async (bytes) => {
        reach.beginHistory();
        const governor = new Governor(4 * 1024 * KiB);
        const credits = await WriteCredits.open(governor, minimum);
        reach.reach("atomic owner admitted");
        let movedIntoMerge = 0;
        const transfer = governor.transferCredit.bind(governor);
        governor.transferCredit = (source, target, bytes) => {
          const moved = transfer(source, target, bytes);
          if (moved && source === credits.rows && target.label === "merge test")
            movedIntoMerge += bytes;
          return moved;
        };
        let holder: Awaited<ReturnType<Governor["admit"]>> | undefined;
        try {
          expect(credits.rows.allocate(bytes)).toBe(true);
          const row = new Uint8Array(bytes).fill(7);
          expect(credits.rows.tryGrow(1024 * KiB)).toBe(true);
          const spare = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          holder = await governor.admit({
            label: "another complete execution",
            minimumBytes: spare,
            spillable: false,
          });
          expect(holder.allocate(spare)).toBe(true);
          const retained = new Uint8Array(spare).fill(9);
          const active = await credits.acquireMerge("merge test", minimum.merge);
          try {
            expect(active.allocate(minimum.merge)).toBe(true);
            const merge = new Uint8Array(minimum.merge).fill(3);
            expect(credits.merge.held).toBe(0);
            expect(credits.rows.allocated).toBe(bytes);
            expect(row[0]).toBe(7);
            expect(retained[0]).toBe(9);
            expect(merge[0]).toBe(3);
            reach.reach("merge while protected holder retained");
            expect(movedIntoMerge).toBeGreaterThan(0);
            reach.reach("idle row credit transferred");
            active.free(minimum.merge);
          } finally {
            credits.releaseMerge(active);
          }
          expect(credits.merge.held).toBe(minimum.merge);
          reach.reach("merge credit reused");
          // Metadata uses the same native accounts: fitting preparations stay synchronous.
          expect(credits.prepareMetadata(bytes)).toBeUndefined();
          expect(credits.metadata.allocate(bytes)).toBe(true);
          const metadata = new Uint8Array(bytes).fill(4);
          expect(metadata[0]).toBe(4);
          credits.metadata.free(bytes);
          reach.reach("metadata step retained and returned");
          credits.rows.free(row.byteLength);
        } finally {
          holder?.close();
          credits.close();
          credits.close();
        }
        expect(governor.peakBytes).toBeLessThanOrEqual(governor.capBytes);
        expect(governor.usedBytes).toBe(0);
        reach.reach("all accounts returned once");
      }),
      { seed, numRuns: 40 },
    );
  });

for (const seed of seedsFor("next-write-native-credit-cancel", [0xb3c2]))
  it(`cancels queued growth before closing its inputs (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.tuple(fc.integer({ min: 1, max: 16 * KiB }), fc.boolean()),
        async ([bytes, local]) => {
          reach.beginHistory();
          const governor = new Governor(4 * 1024 * KiB);
          const credits = await WriteCredits.open(governor, minimum);
          expect(credits.rows.allocate(credits.rows.held)).toBe(true);
          const row = new Uint8Array(credits.rows.allocated).fill(7);
          // Cancellation must wait on real owned buffers, not revocable forecasts.
          const retainedAccounts = [credits.metadata, credits.commits, credits.merge];
          const owned = retainedAccounts.map((account) => {
            const bytes = account.held;
            expect(account.allocate(bytes)).toBe(true);
            return new Uint8Array(bytes).fill(5);
          });
          const spare = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          const holder = await governor.admit({
            label: "protected reader",
            minimumBytes: spare,
            spillable: false,
          });
          expect(holder.allocate(spare)).toBe(true);
          const retained = new Uint8Array(spare).fill(9);
          let settled = false;
          const reason = new Error("write close cancelled growth");
          const controller = new AbortController();
          const pending = credits
            .growTo(
              credits.metadata,
              credits.metadata.held + bytes,
              local ? controller.signal : undefined,
            )
            .then(
              () => {
                settled = true;
                return null;
              },
              (error: unknown) => {
                settled = true;
                return error;
              },
            );
          try {
            for (let turn = 0; turn < 8; turn++) await Promise.resolve();
            expect(settled).toBe(false);
            reach.reach("growth waits on real retained bytes");
            expect(row[0]).toBe(7);
            expect(retained[0]).toBe(9);
            if (local) controller.abort(reason);
            else credits.cancel(reason);
            expect(await pending).toBe(reason);
            reach.reach(local ? "operation cancellation" : "owner cancellation");
            if (local) expect(credits.prepareMerge(minimum.merge)).toBeUndefined();
          } finally {
            credits.cancel(reason);
            await pending;
            credits.rows.free(row.byteLength);
            for (let i = 0; i < retainedAccounts.length; i++) {
              expect(owned[i]?.[0]).toBe(5);
              retainedAccounts[i]?.free(owned[i]?.byteLength ?? 0);
            }
            holder.close();
            credits.close();
          }
          expect(governor.usedBytes).toBe(0);
        },
      ),
      { seed, numRuns: 40 },
    );
  });

it("counts as staying what a reclaim leaves: a refused attempt's metadata too", async () => {
  const governor = new Governor(4 * 1024 * KiB);
  const credits = await WriteCredits.open(governor, minimum);
  // An attempt was refused and funded with 200 KiB, and has not settled.
  let funded = 200 * KiB;
  credits.bindWorkingMinimum(() => ({ metadata: funded }));
  expect(credits.metadata.tryGrow(236 * KiB)).toBe(true);
  const others = credits.retainedWhileOpen() - funded;
  credits.reclaimMetadata();
  expect(credits.metadata.held).toBe(funded);
  funded = 0;
  expect(credits.retainedWhileOpen()).toBe(others);
  credits.reclaimMetadata();
  expect(credits.metadata.held).toBe(0);
  credits.close();
});

it("reaches native write credit states", () => reach.assertReached());
