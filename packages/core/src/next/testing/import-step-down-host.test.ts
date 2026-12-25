/**
 * A cancelled import that cannot reopen before publication steps the owner down: the
 * application's next call reconnects to a new owner over the old database (#71 r8 lead condition,
 * #71 r8 review P3).
 *
 * Law (next/README.md "Portable snapshots through the owner"): the owner steps down and releases its
 * lease; the client reconnects by itself, so its next call starts a new owner over whichever
 * database is live (here the old one, since nothing was published).
 *
 * Real host, connector and lease over the OPFS backend; a finite grant fills the governor at the
 * reopen so it cannot fit at once.
 */
import { expect, it, vi } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { SimLocks } from "../storage/sim-disk.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { Governor, type AdmitOptions, type Grant } from "../memory/governor.js";
import { startNativeOwnerHost } from "../owner/native-boot.js";
import { ProtocolClient } from "../owner/client.js";
import { OwnerConnector } from "../owner/connector.js";
import type { StepDown } from "../owner/protocol.js";
import { FakeLockRegistry } from "./fake-locks.js";
import { ScratchSpillService } from "../spill/scratch-spill.js";
import { snapshotOwner } from "./snapshot-owner-support.js";

it("a cancelled unpublished import steps down, and the next call reconnects to the old database", async () => {
  const source = await snapshotOwner("OPFS", "source");
  const from = await source.current.connect();
  await from.query("create table t(v int)");
  await from.query("insert into t values(1)");
  const bytes = await from.exportSnapshot();
  await source.close();

  const rawBackend = createOpfsBackend({
    name: "db",
    locks: new SimLocks(),
    directory: new MemoryOpfs().root,
  });
  const locks = new FakeLockRegistry();
  const governors = new Set<Governor>();
  const hosts: Array<Promise<Awaited<ReturnType<typeof startNativeOwnerHost>>>> = [];
  let released = 0;
  let armed = false;
  let filler: Grant | undefined;
  const backend: typeof rawBackend = {
    fence: rawBackend.fence,
    async acquire(options) {
      const lease = await rawBackend.acquire(options);
      const release = lease.release.bind(lease);
      (lease as { release: typeof lease.release }).release = async () => {
        const result = await release();
        released++;
        return result;
      };
      return lease;
    },
    open: (lease) => rawBackend.open(lease),
    scratch: (lease) => rawBackend.scratch(lease),
  };
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
  const baseAdmit = Governor.prototype.admit;
  vi.spyOn(Governor.prototype, "admit").mockImplementation(async function (
    this: Governor,
    options: AdmitOptions,
  ) {
    governors.add(this);
    // Armed: the reopen's first admission finds the governor full of finite work.
    if (armed && options.label === "owner startup" && filler === undefined)
      filler = await baseAdmit.call(this, {
        label: "finite",
        minimumBytes: this.capBytes - this.reserveBytes - this.usedBytes - 2 ** 20,
        spillable: false,
      });
    return baseAdmit.call(this, options);
  });
  const control = new AbortController();
  const reason = new Error("the caller cancelled");
  const client = new ProtocolClient();
  const connector = new OwnerConnector({
    database: "db",
    client,
    locks: locks.context(),
    openBroker: null,
    context: () => ({
      kind: "page",
      visible: true,
      superseded: false,
      platform: { mobile: false },
    }),
    startOwner(init) {
      let stopped!: (why: StepDown["reason"]) => void;
      const stoppedPromise = new Promise<StepDown["reason"]>((resolve) => (stopped = resolve));
      const opening = startNativeOwnerHost(
        { ...init, t: "minnow:host" },
        () => backend,
        { memoryLimitBytes: 32 << 20 },
        {
          locks: locks.context(),
          post: (message) => {
            if (message.t === "minnow:stopped") stopped(message.reason);
          },
        },
      );
      hosts.push(opening);
      return {
        ready: opening.then((host) => host.ownerId),
        stopped: stoppedPromise,
        lifecycle: (event) => {
          void opening.then((host) => host.lifecycle(event, { mobile: false }));
        },
        stepDown: async (why) => (await opening).stop(why, true),
        terminate: () => {
          void opening.then((host) => host.stop("closing", false));
        },
      };
    },
  });
  try {
    await connector.start();
    await client.query("create table t(v int)");
    await client.query("insert into t values(-1)");
    // The caller cancels during the sweep, before anything is published.
    // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
    const sweep = ScratchSpillService.prototype.sweep;
    vi.spyOn(ScratchSpillService.prototype, "sweep").mockImplementationOnce(async function (
      this: ScratchSpillService,
    ) {
      control.abort(reason);
      for (let i = 0; i < 8; i++) await new Promise((resolve) => setImmediate(resolve));
      await sweep.call(this);
    });
    armed = true;
    const outcome = await client
      .importSnapshot(bytes, { signal: control.signal })
      .catch((error: unknown) => error);
    // The caller's own reason: nothing was published.
    expect(outcome).toBe(reason);
    // The next call reconnects by itself and reads the old database.
    expect((await client.query("select v from t")).rows()).toEqual([[-1]]);
    armed = false;
    // The owner stepped down and released its lease, with no manual close.
    await vi.waitFor(() => expect(released).toBeGreaterThanOrEqual(1), { timeout: 5000 });
    expect(filler?.held ?? 0).toBeGreaterThan(0);
    filler?.close();
    // A new owner, which takes writes.
    expect(hosts.length).toBeGreaterThan(1);
    await client.query("insert into t values(-2)");
    expect((await client.query("select v from t order by v")).rows()).toEqual([[-2], [-1]]);
  } finally {
    armed = false;
    filler?.close();
    vi.restoreAllMocks();
    connector.close();
    client.close();
    for (const host of hosts) await (await host).stop("closing", true);
    const list = [...governors];
    expect(list.map((governor) => governor.usedBytes)).toEqual(list.map(() => 0));
  }
}, 30_000);
