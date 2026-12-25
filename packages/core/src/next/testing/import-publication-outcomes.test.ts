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
 * - acknowledged: durable; `ImportPublishedError` (40003) when the owner cannot reopen,
 *   even if a redundant slot read would fail;
 * - attempted, its acknowledgement lost: the root slots decide; when they cannot be read,
 *   `ImportOutcomeUnknownError` (40003) with the storage error as `cause`; when the reopen fails
 *   with a storage fault and the slots show the publish, `ImportPublishedError` with that fault as
 *   `cause`
 *   (a bare storage error always means the old database stands).
 * And the import's own funding never blocks it: the publication check is owner work beside what
 * the import keeps (it never queues behind an admission waiting for the import's grants), and the
 * load reports the check among what it keeps (a load one byte above its bound is refused at once).
 */
import { expect, it } from "vitest";
import { ROOT_SLOT_MAX_BYTES } from "../durable-format.js";
import type { AdmitOptions, Grant, NativeGrantGroupOptions } from "../memory/governor.js";
import { decodeRootSlot } from "../storage/root-slot.js";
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
        expect(result).toMatchObject({ name: "ImportOutcomeUnknownError", sqlState: "40003" });
        // What prevented the decision, even when the reopen failed too (#71 r10 review).
        expect((result.cause as Error | undefined)?.message).toContain("slots unavailable");
      });

// P1 1, the other half: the slots can be read, but the reopen fails with a storage fault. Published,
// `ImportPublishedError` with the reopen's fault as cause; unpublished, `ImportNotPublishedError` with the
// publish's fault as cause and the reopen's beside it (the old database stands).
for (const store of STORES)
  for (const wrote of [false, true])
    it(`a lost publish reply beside a failing reopen follows the slots (${store}, wrote ${String(wrote)})`, async () => {
      const backend = backendFor(store);
      const bytes = await archive(1);
      const seen = { armed: false, attempted: false, faulted: false, reads: 0 };
      wrapSessions(backend, (session, key) => {
        if (key === "publish" && seen.armed)
          return async (root: Uint8Array) => {
            if (wrote) await session.publish(root);
            seen.attempted = true;
            throw new Error("the publish reply was lost");
          };
        // The deciding read (both slots, right after the lost reply) succeeds; the reopen's
        // first slot read after it fails.
        if (key === "readRootSlot" && seen.armed && seen.attempted && !seen.faulted)
          return (slot: 0 | 1) => {
            if (++seen.reads <= 2) return session.readRootSlot?.(slot) ?? Promise.resolve(null);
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
        expect(result).toMatchObject({ name: "ImportPublishedError", sqlState: "40003" });
        expect(result.message).toMatch(/published/);
        expect((result.cause as Error | undefined)?.message).toContain("root read failed");
      } else {
        // Attempted, and the store shows nothing published: typed, the fault that stopped the
        // publish its cause (lead ruling 2026-12-01, #71 r11 review P2), the reopen's beside it
        // (#71 r12 review P3: the reopen's took the cause's place).
        expect(result.name).toBe("ImportNotPublishedError");
        expect(result.sqlState).toBe("58030");
        expect((result.cause as Error | undefined)?.message).toBe("the publish reply was lost");
        expect((result as { reopenError?: Error }).reopenError?.message).toContain(
          "root read failed",
        );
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
// fail: `ImportPublishedError`, cancelled or not.
for (const store of STORES)
  for (const cap of [22, 64])
    for (const cancel of [false, true])
      it(`answers an acknowledged publish as published (${store}, ${String(cap)} MiB, cancel ${String(cancel)})`, async () => {
        const backend = backendFor(store);
        await seedOld(backend);
        const bytes = await archive(1);
        const seen: {
          acknowledged: boolean;
          filler?: Grant;
          unregister?: () => void;
          checkAtReopen?: number;
          checkAtCleanup?: number;
        } = {
          acknowledged: false,
        };
        // The check's grants: released on the acknowledgement (lead ruling 2026-11-30).
        const checks: Grant[] = [];
        // Read again at the cleanup's first scratch truncate after the acknowledgement: the
        // reserve is gone by then, not only by the reopen.
        const scratch = backend.scratch.bind(backend);
        backend.scratch = (...args: Parameters<typeof scratch>) => {
          const real = scratch(...args);
          if (real === null) return real;
          return new Proxy(real, {
            get(target, key) {
              if (key === "truncate")
                return (...values: Parameters<typeof target.truncate>) => {
                  if (seen.acknowledged)
                    seen.checkAtCleanup ??= checks.reduce((sum, grant) => sum + grant.held, 0);
                  return target.truncate(...values);
                };
              const value: unknown = Reflect.get(target, key, target);
              return typeof value === "function"
                ? (value as (...a: unknown[]) => unknown).bind(target)
                : value;
            },
          });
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
            seen.checkAtReopen ??= checks.reduce((sum, grant) => sum + grant.held, 0);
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
          const grant = await admit(options);
          if (options.label === "snapshot publication check") checks.push(grant);
          return grant;
        };
        const result = await outcome(owner.client.importSnapshot(bytes, { signal: stop.signal }));
        expect(seen.acknowledged).toBe(true);
        seen.acknowledged = false;
        seen.unregister?.();
        seen.filler?.close();
        await owner.close();
        expect(await freshRows(backend, cap)).toEqual([[1]]);
        if (result === "ok") throw new Error("the import succeeded");
        expect(result).toMatchObject({ name: "ImportPublishedError", sqlState: "40003" });
        expect(result.message).toMatch(/published/);
        expect(seen.checkAtReopen, "the reserve, released on the acknowledgement").toBe(0);
        expect(seen.checkAtCleanup, "the reserve, released before the cleanup").toBe(0);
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
      reads: number;
      physical?: Uint8Array;
      filler?: Grant;
    } = { capture: false, armed: false, publishes: 0, reads: 0 };
    wrapSessions(backend, (session, key) => {
      if (key === "publish" && seen.armed)
        return async (root: Uint8Array) => {
          seen.publishes++;
          await session.publish(root);
        };
      // Observe calls even if the owner obtained the reader before cancellation.
      if (key === "readRootSlot") {
        const read = session.readRootSlot?.bind(session);
        if (read !== undefined)
          return (slot: 0 | 1) => {
            if (seen.capture) seen.reads++;
            return read(slot);
          };
      }
      // These access the backing slots without calling readRootSlot on the proxy.
      if (key === "readRoot" || key === "readPreviousRoot")
        return () => {
          if (seen.capture) seen.reads++;
          return session[key]();
        };
      return undefined;
    });
    // Put the old row in a published snapshot. The size does not matter: a pre-publish
    // cancellation must not read either slot at all to decide the outcome.
    const first = await openOwner(backend, 64);
    await first.client.importSnapshot(await archive(-1));
    await first.close();
    const target = await openOwner(backend, 64);
    const bytes = await archive(1);
    const g = target.g;
    const admit = g.admit.bind(g);
    g.admit = async (options: AdmitOptions) => {
      if (options.label === "snapshot publication check") {
        // The outcome can be decided before startup tries to reopen the old database.
        seen.capture = true;
        await abortAndSettle(stop, reason);
      }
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
    expect(seen.reads, "slot reads after a pre-publish cancellation").toBe(0);
  }, 180_000);

// P2 (lead ruling 2026-11-30, torn slot): the slot an interrupted publish tore has no decoded root
// to size from; the check reserves the most a slot holds (`ROOT_SLOT_MAX_BYTES`) for every slot
// read: the baseline before the load, and the deciding read after a lost acknowledgement. Every
// read happens while the check holds at least what it returns.
for (const store of STORES)
  it(`funds a torn slot's read from the check's reserve (${store})`, async () => {
    const backend = backendFor(store);
    await seedOld(backend);
    // The older slot is the one an interrupted publish would tear.
    const lease = await backend.acquire();
    const session = await backend.open(lease);
    const sequences: number[] = [];
    for (const slot of [0, 1] as const)
      sequences.push(
        decodeRootSlot((await session.readRootSlot?.(slot)) ?? null, true)?.sequence ?? -1,
      );
    await session.close();
    await lease.release();
    const torn = (sequences[0] ?? -1) > (sequences[1] ?? -1) ? 1 : 0;
    const bytes = await archive(1);
    const checks: Grant[] = [];
    const reads: Array<{ readonly raw: number; readonly held: number }> = [];
    // What the check holds while the load is admitted, and when the reopen starts.
    const lifetime: { atLoad?: number; atReopen?: number } = {};
    const seen: {
      armed: boolean;
      published: boolean;
      filler?: Grant;
      unregister?: (() => void) | undefined;
    } = {
      armed: false,
      published: false,
    };
    wrapSessions(backend, (io, key) => {
      if (key === "readRootSlot")
        return async (slot: 0 | 1) => {
          // The older slot is torn, and the publish tears it again (root-slot.ts: a torn write
          // damages only the slot being written).
          const raw =
            seen.armed && slot === torn
              ? new Uint8Array(ROOT_SLOT_MAX_BYTES).fill(0x5a)
              : ((await io.readRootSlot?.(slot)) ?? null);
          if (seen.armed)
            reads.push({
              raw: raw?.length ?? 0,
              held: checks.reduce((sum, grant) => sum + grant.held, 0),
            });
          return raw;
        };
      if (key === "publish" && seen.armed)
        return () => {
          seen.published = true;
          return Promise.reject(new Error("the publish tore its slot and its reply was lost"));
        };
      return undefined;
    });
    const target = await openOwner(backend, 64);
    const g = target.g;
    const admit = g.admit.bind(g);
    g.admit = async (options: AdmitOptions) => {
      // The reopen finds no room: its outcome is decided from the slots.
      if (seen.published && options.label === "native owner startup")
        lifetime.atReopen ??= checks.reduce((sum, grant) => sum + grant.held, 0);
      if (seen.published && options.label === "native owner startup" && seen.filler === undefined) {
        const filler = await admit({
          label: "independent owner",
          minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes - 1024,
          spillable: false,
        });
        seen.filler = filler;
        seen.unregister = g.registerPermanent(() => filler.held, "independent owner");
      }
      const grant = await admit(options);
      if (options.label === "snapshot publication check") checks.push(grant);
      return grant;
    };
    const group = g.admitGroup.bind(g);
    g.admitGroup = (options: NativeGrantGroupOptions) => {
      if (options.label === "portable snapshot load")
        lifetime.atLoad ??= checks.reduce((sum, grant) => sum + grant.held, 0);
      return group(options);
    };
    seen.armed = true;
    const result = await outcome(target.client.importSnapshot(bytes));
    seen.armed = false;
    seen.unregister?.();
    seen.filler?.close();
    await target.close();
    expect(await freshRows(backend, 64)).toEqual([[-1]]);
    if (result === "ok") throw new Error("the reopen fit");
    expect(result.name).toBe("ImportNotPublishedError");
    expect(result.sqlState).toBe("58030");
    // The baseline read and the deciding read, each slot.
    expect(reads.length).toBeGreaterThanOrEqual(4);
    expect(reads.filter((read) => read.raw === ROOT_SLOT_MAX_BYTES)).toHaveLength(2);
    for (const read of reads) expect(read.raw).toBeLessThanOrEqual(read.held);
    // Held only for the reads: released after the baseline, and before the reopen.
    expect(lifetime).toEqual({ atLoad: 0, atReopen: 0 });
  });

// Lead ruling 2026-11-30: the reserve is charged beside the import's funding, so an import whose
// cap cannot hold it there is refused before it starts, typed, and the old database stays.
for (const store of STORES)
  it(`refuses an import whose cap cannot hold the check's reserve, up front (${store})`, async () => {
    const backend = backendFor(store);
    await seedOld(backend);
    const bytes = await archive(1);
    const seen: { publishes: number; armed: boolean; loads: number } = {
      publishes: 0,
      armed: false,
      loads: 0,
    };
    wrapSessions(backend, (io, key) => {
      if (key === "publish" && seen.armed)
        return async (root: Uint8Array) => {
          seen.publishes++;
          await io.publish(root);
        };
      return undefined;
    });
    const target = await openOwner(backend, 64);
    const g = target.g;
    const admit = g.admit.bind(g);
    const group = g.admitGroup.bind(g);
    g.admitGroup = (options: NativeGrantGroupOptions) => {
      if (options.label === "portable snapshot load") seen.loads++;
      return group(options);
    };
    const other: {
      filler?: Grant | undefined;
      unregister?: (() => void) | undefined;
      refusedAt?: string;
    } = {};
    g.admit = async (options: AdmitOptions) => {
      if (options.label === "snapshot publication check" && other.filler === undefined) {
        // Another owner's lifetime holding, held for real, leaves the check's bound beside the
        // import's funding one byte short of the reserve: refused at once, before the spool and
        // the load.
        const holdings = options.holdings?.();
        if (holdings === undefined) throw new Error("the check reports the import's funding");
        const short = g.servableNow(holdings) - options.minimumBytes + 1;
        const [filler] = await group({
          label: "other owner",
          includesProgress: true,
          grants: [{ label: "other owner", minimumBytes: short, spillable: false }],
        });
        other.filler = filler;
        other.unregister = g.registerPermanent(() => filler?.held ?? 0, "other owner");
        try {
          return await admit(options);
        } catch (error) {
          other.refusedAt = "check";
          throw error;
        }
      }
      return admit(options);
    };
    seen.armed = true;
    const result = await outcome(target.client.importSnapshot(bytes));
    seen.armed = false;
    other.unregister?.();
    other.filler?.close();
    await target.close();
    expect(await freshRows(backend, 64)).toEqual([[-1]]);
    expect(seen.publishes).toBe(0);
    expect(other.refusedAt).toBe("check");
    expect(seen.loads, "refused before the load").toBe(0);
    if (result === "ok") throw new Error("the import ran");
    expect(result.sqlState).toBe("53200");
  });

// The reserve taken at the attempt is owner work that waits beside the load's grant: an ordinary
// admission queued then (one that does not fit now) neither refuses the publish nor goes first.
for (const store of STORES)
  it(`funds the attempt's reserve while an ordinary admission waits (${store})`, async () => {
    const backend = backendFor(store);
    await seedOld(backend);
    const bytes = await archive(1);
    const stop = new AbortController();
    const seen: { queued?: Promise<unknown>; published: boolean } = { published: false };
    // Withdrawn once the publish is acknowledged: left waiting, it takes the room the reopen needs.
    wrapSessions(backend, (io, key) =>
      key === "publish"
        ? async (root: Uint8Array) => {
            await io.publish(root);
            seen.published = true;
            stop.abort(new Error("done"));
          }
        : undefined,
    );
    const target = await openOwner(backend, 64);
    const g = target.g;
    const group = g.admitGroup.bind(g);
    g.admitGroup = async (options: NativeGrantGroupOptions) => {
      const grants = await group(options);
      // Once the load holds its grant, an ordinary request that does not fit now waits through
      // the attempt.
      if (options.label === "portable snapshot load" && seen.queued === undefined) {
        // All the room a request holding nothing may ever have: it waits for the import's.
        seen.queued = g
          .admit({
            label: "ordinary reader",
            minimumBytes: g.servableNow({ grants: [] }),
            spillable: false,
            signal: stop.signal,
          })
          .then(
            (grant) => {
              grant.close();
              return "served";
            },
            (error: unknown) => error,
          );
      }
      return grants;
    };
    const result = await outcome(target.client.importSnapshot(bytes));
    stop.abort(new Error("done"));
    const queued = await seen.queued;
    await target.close();
    expect(seen.queued, "queued at the load").toBeDefined();
    expect(seen.published, "the attempt's reserve did not refuse the publish").toBe(true);
    expect(result).toBe("ok");
    expect(await freshRows(backend, 64)).toEqual([[1]]);
    // Still waiting when withdrawn: the owner work went first.
    expect((queued as Error).message).toBe("done");
  });
