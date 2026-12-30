/**
 * Room that a cache sets aside for work of its own, and gives back only while something waits.
 *
 * Law: governor.ts, rules 2 and 6. Caches are evicted before anything waits, and requests are served
 * in their order. Live queries set room aside for the results they are about to make
 * (live/runtime.ts): that work may be behind the very request that needs the room.
 */
import { expect, it } from "vitest";
import { Governor, type Grant } from "./governor.js";

const MiB = 1 << 20;

/** `bytes` set aside, of which the cache gives any part back while a request is queued. */
function setAside(governor: Governor, bytes: number) {
  let left = bytes;
  const cache = governor.registerCache({
    label: "set aside",
    get evictableBytes() {
      return governor.queued ? left : 0;
    },
    evict: (wanted) => {
      const freed = Math.min(wanted, left);
      left -= freed;
      cache.release(freed);
      return freed;
    },
  });
  expect(cache.charge(bytes, true)).toBe(true);
  return {
    get left() {
      return left;
    },
  };
}
const settle = () => new Promise((resolve) => setImmediate(resolve));

it("the head of the queue gets it, with nothing running, and nobody passes the head", async () => {
  const governor = new Governor(128 * MiB);
  const usable = governor.capBytes - governor.reserveBytes;
  const running = governor.tryAdmit({
    label: "running",
    minimumBytes: 40 * MiB,
    spillable: false,
  });
  const room = setAside(governor, 8 * MiB);
  const served: string[] = [];
  const grants: Grant[] = [];
  const ask = (label: string, minimumBytes: number) =>
    void governor.admit({ label, minimumBytes, spillable: false }).then((grant) => {
      served.push(label);
      grants.push(grant);
    });
  // Everything but 2 MiB: neither the running statement nor the room may stay.
  ask("large", usable - 2 * MiB);
  // The live run the room is for, and a small write.
  ask("live run", 64 * 1024);
  ask("write", 4 * MiB);
  await settle();
  // They would fit now. The large one asked before them.
  expect(served).toEqual([]);
  expect(governor.queueLengths.admissions + governor.queueLengths.session).toBe(3);
  running?.close();
  await settle();
  expect(served).toEqual(["large", "live run"]);
  expect(room.left).toBeLessThanOrEqual(2 * MiB);
  grants[0]?.close();
  await settle();
  expect(served).toEqual(["large", "live run", "write"]);
  for (const grant of grants) grant.close();
  expect(governor.usedBytes).toBe(room.left);
});

it("a request that is served at once does not get it, and none is refused for it", async () => {
  const governor = new Governor(64 * MiB);
  const usable = governor.capBytes - governor.reserveBytes;
  const room = setAside(governor, 8 * MiB);
  expect(governor.queued).toBe(false);
  // The run itself first asks like this, for memory it can do without.
  const minimumBytes = usable - 4 * MiB;
  expect(governor.tryAdmit({ label: "at once", minimumBytes, spillable: false })).toBeNull();
  expect(governor.canAdmitNow(minimumBytes, false)).toBe(false);
  expect(room.left).toBe(8 * MiB);
  // Waiting for it is another matter: only this room is in its way.
  const grant = await governor.admit({ label: "waits", minimumBytes, spillable: false });
  expect(governor.queued).toBe(false);
  expect(room.left).toBeLessThanOrEqual(4 * MiB);
  grant.close();
});
