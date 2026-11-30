/**
 * What a snapshot import answers when its reopen ends early, by how far publication got (#71 r9
 * review: P1 1, P1 2, P1 3, and the P2s on an acknowledged publish and a cancel before any publish).
 * Both store adapters; each case ends with a fresh open that reads which database is live.
 *
 * Law (lead rulings 2026-11-30; memory/README.md "Holder inventory"; storage/contract.ts guarantee
 * 1, a resolved publish is durable): the answer is decided from how far publication got, never from
 * a bare storage error when the outcome is unknown or published:
 * - never attempted: the old database stands; the caller's reason when it cancelled, read from
 *   nothing (no slot read without its funding);
 * - acknowledged: durable; the typed 53200 saying the snapshot was published when the owner cannot
 *   reopen, even if a redundant slot read would fail;
 * - attempted, its acknowledgement lost: the root slots decide; when they cannot be read,
 *   `ImportOutcomeUnknownError` (40003) with the storage error as `cause`; when the reopen fails
 *   with a storage fault and the slots show the publish, the typed 53200 with that fault as `cause`
 *   (a bare storage error always means the old database stands).
 * And the import's own funding never blocks it: the publication check is owner work beside what
 * the import keeps (it never queues behind an admission waiting for the import's grants), and the
 * load reports the check among what it keeps (a load one byte above its bound is refused at once).
 */
import { expect, it } from "vitest";
import type { AdmitOptions, Grant, NativeGrantGroupOptions } from "../memory/governor.js";
import {
  abortAndSettle,
  archive,
  backendFor,
  freshRows,
  MIB,
  openOwner,
  outcome,
  seedOld,
  STORES,
  wrapSessions,
} from "./import-outcome-support.js";

// P1 1: the publish's reply is lost (after or without a durable write), and the slots cannot be
// read until reconnect, so the reopen fails too: unknown, with the storage error as its cause.
for (const store of STORES)
  for (const wrote of [false, true])
    for (const cancel of [false, true])
      it(`a lost publish reply beside unreadable slots is unknown (${store}, wrote ${String(wrote)}, cancel ${String(cancel)})`, async () => {
        const backend = backendFor(store);
        const bytes = await archive(1);
        const stop = new AbortController();
        const reason = new Error("the caller cancelled");
        const seen = { armed: false, attempted: false, failedReads: 0 };
        wrapSessions(backend, (session, key) => {
          if (key === "publish" && seen.armed)
            return async (root: Uint8Array) => {
              if (wrote) await session.publish(root);
              seen.attempted = true;
              if (cancel) await abortAndSettle(stop, reason);
              throw new Error("the publish reply was lost");
            };
          if (key === "readRootSlot" && seen.armed && seen.attempted)
            return () => {
              seen.failedReads++;
              return Promise.reject(new Error("slots unavailable until reconnect"));
            };
          return undefined;
        });
        await seedOld(backend);
        const target = await openOwner(backend, 64);
        seen.armed = true;
        const result = await outcome(target.client.importSnapshot(bytes, { signal: stop.signal }));
        seen.armed = false;
        await target.close();
        expect(await freshRows(backend, 64)).toEqual([[wrote ? 1 : -1]]);
        expect(seen.attempted).toBe(true);
        expect(seen.failedReads).toBeGreaterThan(0);
        if (result === "ok") throw new Error("the import succeeded");
        expect(result.sqlState).toBe("40003");
        expect((result.cause as Error | undefined)?.message).toContain("slots unavailable");
      });

// P1 1, the other half: the slots can be read, but the reopen fails with a storage fault. Published,
// the typed 53200 with the fault as cause; unpublished, the fault itself (the old database stands).
for (const store of STORES)
  for (const wrote of [false, true])
    it(`a lost publish reply beside a failing reopen follows the slots (${store}, wrote ${String(wrote)})`, async () => {
      const backend = backendFor(store);
      const bytes = await archive(1);
      const seen = { armed: false, attempted: false, faulted: false };
      wrapSessions(backend, (session, key) => {
        if (key === "publish" && seen.armed)
          return async (root: Uint8Array) => {
            if (wrote) await session.publish(root);
            seen.attempted = true;
            throw new Error("the publish reply was lost");
          };
        // The reopen's first slot read fails; the deciding read after it succeeds.
        if (key === "readRootSlot" && seen.armed && seen.attempted && !seen.faulted)
          return () => {
            seen.faulted = true;
            return Promise.reject(new Error("the reopen's root read failed"));
          };
        return undefined;
      });
      await seedOld(backend);
      const target = await openOwner(backend, 64);
      seen.armed = true;
      const result = await outcome(target.client.importSnapshot(bytes));
      seen.armed = false;
      await target.close();
      expect(await freshRows(backend, 64)).toEqual([[wrote ? 1 : -1]]);
      expect(seen.faulted, "the reopen read a slot").toBe(true);
      if (result === "ok") throw new Error("the import succeeded");
      if (wrote) {
        expect(result.sqlState).toBe("53200");
        expect(result.message).toMatch(/published/);
        expect((result.cause as Error | undefined)?.message).toContain("root read failed");
      } else {
        expect(result.sqlState).toBeUndefined();
        expect(result.message).toContain("root read failed");
      }
    });

// P1 2: an ordinary admission waits for nearly all the memory the import holds; the 90 B check
// must not queue behind it (neither could ever go). A watchdog withdraws the competitor after
// 250 ms: the check must be served before it fires.
for (const store of STORES)
  for (const cap of [26, 64])
    it(`serves the publication check before an admission waiting for the import (${store}, ${String(cap)} MiB)`, async () => {
      const backend = backendFor(store);
      const bytes = await archive(1);
      await seedOld(backend);
      const target = await openOwner(backend, cap);
      const g = target.g;
      const admit = g.admit.bind(g);
      const stop = new AbortController();
      const reason = new Error("the watchdog withdrew the competitor");
      const seen: { watchdog: boolean; peer?: Promise<string> } = { watchdog: false };
      g.admit = async (options: AdmitOptions) => {
        if (options.label !== "snapshot publication check") return admit(options);
        seen.peer = admit({
          label: "finite competitor",
          minimumBytes: g.usableCapacity(false),
          spillable: false,
          signal: stop.signal,
        }).then(
          (grant) => {
            grant.close();
            return "served";
          },
          (error: unknown) => (error === reason ? "withdrawn" : String(error)),
        );
        const timer = setTimeout(() => {
          seen.watchdog = true;
          stop.abort(reason);
        }, 250);
        try {
          return await admit(options);
        } finally {
          clearTimeout(timer);
          stop.abort(reason);
        }
      };
      const result = await outcome(target.client.importSnapshot(bytes));
      await seen.peer;
      await target.close();
      expect(await freshRows(backend, cap)).toEqual([[1]]);
      expect(result).toBe("ok");
      expect(seen.watchdog, "the check waited for the watchdog").toBe(false);
    });

// P1 3: beside another owner's lifetime holding, the load asks one byte more than its bound with
// the check counted: refused at once (53200), never left waiting for the watchdog.
for (const store of STORES)
  for (const cap of [26, 64])
    it(`counts the publication check in the load's holdings (${store}, ${String(cap)} MiB)`, async () => {
      const backend = backendFor(store);
      const bytes = await archive(1);
      await seedOld(backend);
      const target = await openOwner(backend, cap);
      const g = target.g;
      const stop = new AbortController();
      const reason = new Error("the watchdog withdrew the load");
      const single = g.admit.bind(g);
      const group = g.admitGroup.bind(g);
      const seen: {
        check?: Grant;
        filler?: Grant;
        unregister?: (() => void) | undefined;
        timer?: ReturnType<typeof setTimeout>;
        waited: boolean;
        observed: boolean;
      } = { waited: false, observed: false };
      const release = () => {
        clearTimeout(seen.timer);
        seen.unregister?.();
        seen.unregister = undefined;
        seen.filler?.close();
      };
      g.admit = async (options: AdmitOptions) => {
        if (options.label === "native owner startup") release();
        const grant = await single(options);
        if (options.label === "snapshot publication check") seen.check = grant;
        return grant;
      };
      g.admitGroup = async (options: NativeGrantGroupOptions) => {
        const ask = options.grants[0]?.minimumBytes ?? 0;
        const check = seen.check;
        if (
          options.label !== "portable snapshot load" ||
          seen.observed ||
          ask <= MIB ||
          check === undefined
        )
          return group(options);
        seen.observed = true;
        const input = options.holdings?.().retainedInput?.() ?? 0;
        // Leaves the load exactly one byte short beside its input, the lifetime holdings and the
        // check it holds.
        const other = g.capBytes - ask - (input + g.permanentBytes + check.held - 1);
        const [filler] = await group({
          label: "other owner",
          includesProgress: true,
          grants: [
            { label: "other owner's lifetime holding", minimumBytes: other, spillable: false },
          ],
        });
        if (filler === undefined) throw new Error("the filler");
        seen.filler = filler;
        seen.unregister = g.registerPermanent(() => filler.held);
        seen.timer = setTimeout(() => {
          seen.waited = true;
          void abortAndSettle(stop, reason);
        }, 250);
        return group(options);
      };
      const result = await outcome(target.client.importSnapshot(bytes, { signal: stop.signal }));
      release();
      await target.close();
      expect(await freshRows(backend, cap)).toEqual([[-1]]);
      expect(seen.observed).toBe(true);
      expect(seen.waited, "the load waited for the watchdog").toBe(false);
      if (result === "ok") throw new Error("the import succeeded");
      expect(result.sqlState).toBe("53200");
    });

// P2: the publish resolved (durable), then the reopen cannot fit and a redundant slot read would
// fail: the typed 53200 saying the snapshot was published, cancelled or not.
for (const store of STORES)
  for (const cap of [22, 64])
    for (const cancel of [false, true])
      it(`answers an acknowledged publish as published (${store}, ${String(cap)} MiB, cancel ${String(cancel)})`, async () => {
        const backend = backendFor(store);
        await seedOld(backend);
        const bytes = await archive(1);
        const seen: { acknowledged: boolean; filler?: Grant; unregister?: () => void } = {
          acknowledged: false,
        };
        wrapSessions(backend, (session, key) => {
          if (key === "publish")
            return async (root: Uint8Array) => {
              await session.publish(root);
              seen.acknowledged = true;
            };
          if (key === "readRootSlot" && seen.acknowledged)
            return () => Promise.reject(new Error("storage unavailable after the publish"));
          return undefined;
        });
        const owner = await openOwner(backend, cap);
        const g = owner.g;
        const stop = new AbortController();
        const admit = g.admit.bind(g);
        g.admit = async (options: AdmitOptions) => {
          if (seen.acknowledged && options.label === "native owner startup") {
            const available = g.capBytes - g.reserveBytes - g.usedBytes;
            const filler = await admit({
              label: "independent owner",
              minimumBytes: available - 4096,
              spillable: false,
            });
            seen.filler = filler;
            seen.unregister = g.registerPermanent(() => filler.held, "independent owner");
            if (cancel) await abortAndSettle(stop, new Error("cancelled after the publish"));
          }
          return admit(options);
        };
        const result = await outcome(owner.client.importSnapshot(bytes, { signal: stop.signal }));
        expect(seen.acknowledged).toBe(true);
        seen.acknowledged = false;
        seen.unregister?.();
        seen.filler?.close();
        await owner.close();
        expect(await freshRows(backend, cap)).toEqual([[1]]);
        if (result === "ok") throw new Error("the import succeeded");
        expect(result.sqlState).toBe("53200");
        expect(result.message).toMatch(/published/);
      });

// P2: cancelled before any publish (at the check's admission, or as the first slot read fails),
// with the reopen blocked: the caller's reason, nothing published, the old database live.
for (const store of STORES)
  for (const cap of [22, 64])
    for (const stage of ["check admission", "initial slot read"] as const)
      it(`answers a cancel before any publish with the caller's reason (${store}, ${String(cap)} MiB, ${stage})`, async () => {
        const backend = backendFor(store);
        const stop = new AbortController();
        const reason = new Error("the caller cancelled");
        const seen: { armed: boolean; publishes: number; filler?: Grant } = {
          armed: false,
          publishes: 0,
        };
        wrapSessions(backend, (session, key) => {
          if (key === "publish" && seen.armed)
            return async (root: Uint8Array) => {
              seen.publishes++;
              await session.publish(root);
            };
          if (
            key === "readRootSlot" &&
            seen.armed &&
            stage === "initial slot read" &&
            !stop.signal.aborted
          )
            return async () => {
              await abortAndSettle(stop, reason);
              throw new Error("initial slot I/O");
            };
          return undefined;
        });
        await seedOld(backend);
        const bytes = await archive(1);
        const target = await openOwner(backend, cap);
        const g = target.g;
        const admit = g.admit.bind(g);
        g.admit = async (options: AdmitOptions) => {
          if (options.label === "snapshot publication check" && stage === "check admission")
            await abortAndSettle(stop, reason);
          if (options.label === "native owner startup")
            seen.filler = await admit({
              label: "finite holder",
              minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes - MIB,
              spillable: false,
            });
          return admit(options);
        };
        seen.armed = true;
        const result = await outcome(target.client.importSnapshot(bytes, { signal: stop.signal }));
        seen.armed = false;
        seen.filler?.close();
        await target.close();
        expect(await freshRows(backend, cap)).toEqual([[-1]]);
        expect(seen.publishes).toBe(0);
        expect(result).toBe(reason);
      });

// P2: cancelled at the check's admission, with a physically allocated buffer holding the rest of
// the cap: no slot is read (nothing was published), so nothing is read outside the cap.
for (const store of STORES)
  it(`reads no slot without its funding after a cancel before any publish (${store})`, async () => {
    const backend = backendFor(store);
    const stop = new AbortController();
    const reason = new Error("cancelled before the check's credit");
    const seen: {
      capture: boolean;
      armed: boolean;
      publishes: number;
      reads: Array<{ raw: number; beside: number }>;
      physical?: Uint8Array;
      filler?: Grant;
    } = { capture: false, armed: false, publishes: 0, reads: [] };
    let capBytes = 0;
    wrapSessions(backend, (session, key) => {
      if (key === "publish" && seen.armed)
        return async (root: Uint8Array) => {
          seen.publishes++;
          await session.publish(root);
        };
      if (key === "readRootSlot" && seen.capture)
        return async (slot: 0 | 1) => {
          const raw = (await session.readRootSlot?.(slot)) ?? null;
          seen.reads.push({
            raw: raw?.length ?? 0,
            beside: capBytes - (seen.physical?.length ?? 0),
          });
          return raw;
        };
      return undefined;
    });
    // A large old root (1,153 tables): the slot the deciding read would load.
    const first = await openOwner(backend, 64);
    await first.client.importSnapshot(await archive(-1, 1152));
    await first.close();
    const target = await openOwner(backend, 64);
    const bytes = await archive(1);
    const g = target.g;
    capBytes = g.capBytes;
    const admit = g.admit.bind(g);
    g.admit = async (options: AdmitOptions) => {
      if (options.label === "snapshot publication check") await abortAndSettle(stop, reason);
      if (options.label === "native owner startup") {
        const [filler] = await g.admitGroup({
          label: "other",
          includesProgress: true,
          grants: [{ label: "other", minimumBytes: g.capBytes - g.usedBytes, spillable: false }],
        });
        if (filler === undefined) throw new Error("the filler");
        expect(filler.allocate(filler.held)).toBe(true);
        seen.filler = filler;
        seen.physical = new Uint8Array(filler.held).fill(1);
        seen.capture = true;
      }
      return admit(options);
    };
    seen.armed = true;
    const result = await outcome(target.client.importSnapshot(bytes, { signal: stop.signal }));
    seen.armed = false;
    seen.capture = false;
    const physical = seen.physical,
      filler = seen.filler;
    if (physical === undefined || filler === undefined) throw new Error("the reopen ran");
    expect(physical.at(-1)).toBe(1);
    filler.free(physical.length);
    filler.close();
    await target.close();
    expect(await freshRows(backend, 64)).toEqual([[-1]]);
    expect(seen.publishes).toBe(0);
    expect(result).toBe(reason);
    for (const read of seen.reads) expect(read.raw).toBeLessThanOrEqual(read.beside);
  }, 180_000);
