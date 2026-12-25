/**
 * One answer for every fault after the root write was called (#71 r10 review, Astra xhigh, P1 1,
 * P1 2, P2 ×2), through the real owner protocol, on both native adapters. A fresh open reads which
 * database is live: the old one holds -1, the import 1.
 *
 * Law (lead rulings 2026-11-30; storage/contract.ts guarantee 1, `publish`; next/README.md "Import
 * replaces the target"):
 * - one function decides the answer (`importAnswer`), and every fault after the root write was
 *   called reaches it, the cleanup's among them: a bare storage error escapes only when the store
 *   shows the old database stands;
 * - "attempted" is set immediately before the store's root write, "acknowledged" when it resolves,
 *   with nothing between: the metadata work around the write is outside;
 * - each publish writes the next sequence, so one readable slot holding a newer root proves the
 *   import published, whatever the other slot does;
 * - a caller that cancelled, where the old database is shown to stand, gets its own reason,
 *   whatever else failed (the reopen among them);
 * - unknown (40003) carries what prevented the decision as its cause.
 */
import { expect, it } from "vitest";
import type { AdmitOptions } from "../memory/governor.js";
import type { StoreSession } from "../storage/contract.js";
import { ROOT_SLOT_MAX_BYTES } from "../durable-format.js";
import { decodeRootSlot } from "../storage/root-slot.js";
import {
  STORES,
  abortAndSettle,
  archive,
  backendFor,
  freshRows,
  openOwner,
  outcome,
  seedOld,
  wrapSessions,
} from "./import-outcome-support.js";

// P1 1: a cleanup fault after a durable publish was answered bare though the import committed.
for (const store of STORES)
  for (const reply of ["delivered", "lost"] as const)
    for (const cancel of [false, true])
      it(`answers a cleanup fault after the publish from the store (${store}, reply ${reply}, cancel ${String(cancel)})`, async () => {
        const backend = backendFor(store);
        await seedOld(backend);
        const bytes = await archive(1);
        const stop = new AbortController(),
          reason = new Error("the caller cancelled");
        const seen = { published: false, failures: 0 };
        const scratch = backend.scratch.bind(backend);
        backend.scratch = (...args: Parameters<typeof scratch>) => {
          const real = scratch(...args);
          if (real === null) return real;
          return new Proxy(real, {
            get(target, key) {
              if (key === "truncate")
                return async (...values: Parameters<typeof target.truncate>) => {
                  if (seen.published && seen.failures === 0) {
                    seen.failures++;
                    if (cancel) await abortAndSettle(stop, reason);
                    throw new Error("post-publication scratch truncate failed");
                  }
                  return target.truncate(...values);
                };
              const value: unknown = Reflect.get(target, key, target);
              return typeof value === "function"
                ? (value as (...a: unknown[]) => unknown).bind(target)
                : value;
            },
          });
        };
        wrapSessions(backend, (session, key) =>
          key === "publish"
            ? async (root: Uint8Array) => {
                await session.publish(root);
                seen.published = true;
                if (reply === "lost") throw new Error("the publish reply was lost");
              }
            : undefined,
        );
        const owner = await openOwner(backend, 64);
        const result = await outcome(owner.client.importSnapshot(bytes, { signal: stop.signal }));
        await owner.close();
        expect(seen.failures, "the cleanup fault was injected").toBe(1);
        expect(await freshRows(backend, 64)).toEqual([[1]]);
        if (result === "ok") throw new Error("the cleanup fault was not answered");
        expect(result).toMatchObject({ name: "ImportPublishedError", sqlState: "40003" });
        expect(result.message).toMatch(/published/);
        expect((result.cause as Error | undefined)?.message).toMatch(/truncate failed/);
      });

// P1 2: a metadata fault inside the space's publish, on either side of the store's root write,
// with the caller cancelling and the root slots unreadable afterwards.
for (const store of STORES)
  for (const side of ["before", "after"] as const)
    it(`marks the attempt at the store's root write (${store}, metadata fault ${side} it)`, async () => {
      const backend = backendFor(store);
      await seedOld(backend);
      const bytes = await archive(1);
      const stop = new AbortController(),
        reason = new Error("the caller cancelled");
      const seen = { armed: false, publishing: false, delivered: 0, faulted: "", reads: 0 };
      wrapSessions(backend, (session, key) => {
        if (key === "publish")
          return async (root: Uint8Array) => {
            await session.publish(root);
            if (seen.armed) seen.delivered++;
          };
        if (key === "readRootSlot" && seen.armed && seen.faulted !== "")
          return () => {
            seen.reads++;
            return Promise.reject(new Error("slots offline for recovery"));
          };
        const metadata = session.metadata?.bind(session);
        if (key === "metadata" && metadata !== undefined)
          return () => {
            const real = metadata();
            if (real === null) return real;
            return new Proxy(real, {
              get(target, name) {
                const value: unknown = Reflect.get(target, name, target);
                if (typeof value !== "function") return value;
                return async (...args: unknown[]) => {
                  const now = side === "after" ? seen.delivered > 0 : seen.delivered === 0;
                  if (seen.armed && seen.publishing && seen.faulted === "" && now) {
                    seen.faulted = String(name);
                    await abortAndSettle(stop, reason);
                    throw new Error(`metadata ${seen.faulted} failed ${side} the root write`);
                  }
                  return (value as (...a: unknown[]) => unknown).apply(target, args);
                };
              },
            });
          };
        return undefined;
      });
      const owner = await openOwner(backend, 64);
      const g = owner.g;
      const admit = g.admit.bind(g);
      let checks = 0;
      // The check taken at the attempt (the second) comes just before the space's publish.
      g.admit = async (options: AdmitOptions) => {
        const grant = await admit(options);
        if (options.label === "snapshot publication check" && ++checks === 2)
          seen.publishing = true;
        return grant;
      };
      seen.armed = true;
      const result = await outcome(owner.client.importSnapshot(bytes, { signal: stop.signal }));
      seen.armed = false;
      await owner.close();
      expect(seen.faulted, "a metadata fault was injected").not.toBe("");
      expect(await freshRows(backend, 64)).toEqual([[side === "after" ? 1 : -1]]);
      if (side === "before") {
        expect(seen.delivered, "the root write never ran").toBe(0);
        expect(result).toBe(reason);
      } else {
        expect(seen.delivered).toBe(1);
        if (result === "ok") throw new Error("the reopen fit with the slots offline");
        expect(result).toMatchObject({ name: "ImportPublishedError", sqlState: "40003" });
        expect(result.message).toMatch(/published/);
      }
    });

// P2: one readable slot holding a newer root proves publication, whatever the other does.
for (const store of STORES)
  for (const toggled of [false, true])
    for (const unreadable of ["older", "newer"] as const)
      it(`decides from one readable slot (${store}, the ${unreadable} slot unreadable${toggled ? ", slots toggled" : ""})`, async () => {
        const backend = backendFor(store);
        await seedOld(backend);
        if (toggled) {
          // One more publish first, so the new root lands in the other slot.
          const first = await openOwner(backend, 64);
          await first.client.importSnapshot(await archive(-1));
          await first.close();
        }
        const bytes = await archive(1);
        const seen = { armed: false, published: false, failed: 0 };
        const baseline: [number, number] = [-1, -1];
        wrapSessions(backend, (session, key) => {
          if (seen.armed && key === "publish")
            return async (root: Uint8Array) => {
              await session.publish(root);
              seen.published = true;
              throw new Error("the publish reply was lost");
            };
          if (seen.armed && key === "readRootSlot")
            return async (slot: 0 | 1) => {
              const read = session.readRootSlot?.bind(session);
              if (read === undefined) throw new Error("no slot reads");
              if (!seen.published) {
                const raw = await read(slot);
                baseline[slot] = decodeRootSlot(raw, true)?.sequence ?? -1;
                return raw;
              }
              const newer = baseline[0] > baseline[1] ? 1 : 0;
              if (slot === (unreadable === "newer" ? newer : 1 - newer)) {
                seen.failed++;
                throw new Error("one slot is unreadable");
              }
              return read(slot);
            };
          return undefined;
        });
        const owner = await openOwner(backend, 64);
        seen.armed = true;
        const result = await outcome(owner.client.importSnapshot(bytes));
        seen.armed = false;
        await owner.close();
        expect(seen.published).toBe(true);
        expect(seen.failed).toBeGreaterThan(0);
        expect(await freshRows(backend, 64)).toEqual([[1]]);
        if (result === "ok") throw new Error("the reopen fit with a slot unreadable");
        expect(result.sqlState).toBe("40003");
        expect(result.name).toBe(
          unreadable === "older" ? "ImportPublishedError" : "ImportOutcomeUnknownError",
        );
      });

// P2: a caller that cancelled where the old database is shown to stand gets its own reason, even
// when the reopen fails; and unknown carries the deciding fault, not the reopen's.
for (const store of STORES)
  for (const mode of [
    "never attempted",
    "lost, the old root",
    "lost, the new root",
    "lost, unreadable",
  ] as const)
    it(`answers a cancelled import whose reopen fails (${store}, ${mode})`, async () => {
      const backend = backendFor(store);
      await seedOld(backend);
      const bytes = await archive(1);
      const stop = new AbortController(),
        reason = new Error("the caller withdrew the import");
      const seen = { armed: false, attempted: false, reopenReads: 0 };
      // Sessions the reopen opened (after the attempt): the deciding reads use the one before.
      const reopened = new WeakSet<StoreSession>();
      const open = backend.open.bind(backend);
      backend.open = async (lease: Parameters<typeof open>[0]) => {
        const session = await open(lease);
        if (seen.armed && seen.attempted) reopened.add(session);
        return session;
      };
      wrapSessions(backend, (session, key) => {
        if (key === "readRootSlot" && seen.armed) {
          const read = session.readRootSlot?.bind(session);
          return async (slot: 0 | 1) => {
            if (read === undefined) throw new Error("no slot reads");
            // The baseline read fails as the caller cancels: never attempted.
            if (mode === "never attempted" && !seen.attempted) {
              seen.attempted = true;
              await abortAndSettle(stop, reason);
              throw new Error("baseline read fault");
            }
            if (!seen.attempted) return read(slot);
            // The reopen's session: its first read fails. The deciding reads, before it: they
            // fail only when nothing can say.
            if (reopened.has(session)) {
              if (++seen.reopenReads === 1) throw new Error("the first reopen read failed");
            } else if (mode === "lost, unreadable") throw new Error("the deciding read failed");
            return read(slot);
          };
        }
        if (key === "publish" && seen.armed)
          return async (root: Uint8Array) => {
            if (mode !== "lost, the old root") await session.publish(root);
            seen.attempted = true;
            await abortAndSettle(stop, reason);
            throw new Error("the publish reply was lost");
          };
        return undefined;
      });
      const owner = await openOwner(backend, 64);
      seen.armed = true;
      const result = await outcome(owner.client.importSnapshot(bytes, { signal: stop.signal }));
      seen.armed = false;
      await owner.close();
      const old = mode === "never attempted" || mode === "lost, the old root";
      expect(await freshRows(backend, 64)).toEqual([[old ? -1 : 1]]);
      expect(seen.reopenReads, "the reopen's read failed").toBeGreaterThan(0);
      if (old) expect(result).toBe(reason);
      else if (mode === "lost, the new root")
        expect(result).toMatchObject({ name: "ImportPublishedError", sqlState: "40003" });
      else
        expect(result).toMatchObject({
          name: "ImportOutcomeUnknownError",
          sqlState: "40003",
          cause: { message: "the deciding read failed" },
        });
    });

// P2 (#71 r11 review): a publish attempted, and the store shows nothing published (it refused the
// write, or the write tore the slot it wrote and the reply was lost). Uncancelled: typed, the
// store's fault as its cause, never bare (lead ruling 2026-12-01); cancelled: the caller's reason.
// When the reopen of the old database is refused too, the store's fault stays the cause and the
// reopen's refusal is beside it (#71 r12 review P3: it took the cause's place, and its SQLSTATE).
for (const store of STORES)
  for (const shape of ["refused", "torn new slot"] as const)
    for (const reopen of ["opens", "refused for memory"] as const)
      for (const cancel of [false, true])
        it(`answers an attempted publish that did not land as not published (${store}, ${shape}, cancel ${String(cancel)}, the reopen ${reopen})`, async () => {
          const backend = backendFor(store);
          await seedOld(backend);
          const bytes = await archive(1);
          const stop = new AbortController(),
            reason = new Error("the caller withdrew");
          // The slot a publish writes: the older one.
          const seen = { armed: false, torn: false, publishes: 0, target: -1, reopenReads: 0 };
          // Sessions the reopen opened (after the publish): their first read is refused.
          const reopened = new WeakSet<StoreSession>();
          const open = backend.open.bind(backend);
          backend.open = async (lease: Parameters<typeof open>[0]) => {
            const session = await open(lease);
            if (seen.armed && seen.publishes > 0) reopened.add(session);
            return session;
          };
          const refusal = Object.assign(new Error("the reopen was refused for memory"), {
            sqlState: "53200",
          });
          wrapSessions(backend, (session, key) => {
            if (key === "readRootSlot" && (seen.torn || reopen === "refused for memory")) {
              const read = session.readRootSlot?.bind(session);
              return async (slot: 0 | 1) => {
                if (
                  reopen === "refused for memory" &&
                  reopened.has(session) &&
                  ++seen.reopenReads === 1
                )
                  throw refusal;
                if (seen.torn && slot === seen.target)
                  return new Uint8Array(ROOT_SLOT_MAX_BYTES).fill(0xa5);
                return read === undefined ? null : read(slot);
              };
            }
            if (key === "publish" && seen.armed)
              return async () => {
                seen.publishes++;
                if (shape === "torn new slot") {
                  const read = session.readRootSlot?.bind(session);
                  if (read === undefined) throw new Error("no slot reads");
                  const [zero, one] = [
                    decodeRootSlot(await read(0), true)?.sequence ?? -1,
                    decodeRootSlot(await read(1), true)?.sequence ?? -1,
                  ];
                  seen.target = zero > one ? 1 : 0;
                  seen.torn = true;
                }
                if (cancel) await abortAndSettle(stop, reason);
                throw new Error(
                  shape === "refused" ? "native publish rejected" : "the publish reply was lost",
                );
              };
            return undefined;
          });
          const owner = await openOwner(backend, 64);
          seen.armed = true;
          const result = await outcome(owner.client.importSnapshot(bytes, { signal: stop.signal }));
          seen.armed = false;
          await owner.close();
          expect(seen.publishes).toBe(1);
          expect(await freshRows(backend, 64)).toEqual([[-1]]);
          if (cancel) {
            expect(result).toBe(reason);
            return;
          }
          if (result === "ok") throw new Error("the import succeeded");
          expect(result.name).toBe("ImportNotPublishedError");
          expect(result.sqlState).toBe("58030");
          expect((result.cause as Error | undefined)?.message).toMatch(/rejected|lost/);
          const beside = (result as { reopenError?: Error }).reopenError;
          if (reopen === "opens") expect(beside).toBeUndefined();
          else {
            expect(seen.reopenReads, "the reopen's read was refused").toBeGreaterThan(0);
            expect(beside?.message).toBe("the reopen was refused for memory");
          }
        });
