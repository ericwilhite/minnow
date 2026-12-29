/** The lock model as Web Locks: a request that was aborted, or whose tab is gone, gets no lock. */
import { expect, it } from "vitest";
import { FakeLockRegistry } from "./fake-locks.js";

it("a waiting request that is aborted after another tab was killed never gets the lock", async () => {
  const registry = new FakeLockRegistry();
  const [holder, killed, tab] = [registry.context(), registry.context(), registry.context()];
  const granted: string[] = [];
  const abort = new AbortController();
  let release: () => void = () => undefined;
  const held = holder.request("a", {}, () => new Promise<void>((resolve) => (release = resolve)));
  const waits = [
    killed.request("a", {}, () => void granted.push("killed")),
    ...["aborted", "waiting"].map((name) => {
      const { signal } = name === "aborted" ? abort : new AbortController();
      return tab.request("a", { signal }, () => void granted.push(name));
    }),
  ];
  const results = Promise.allSettled(waits);
  registry.kill(killed);
  abort.abort();
  release();
  await held;
  expect((await results).map(({ status }) => status)).toEqual([
    "rejected",
    "rejected",
    "fulfilled",
  ]);
  expect(granted).toEqual(["waiting"]);
});
