/**
 * A cancelled import that cannot reopen before publication steps the owner down: the
 * application's next call gets a typed error that says to reconnect, and reconnecting opens the
 * old database (#71 r8 lead condition, #71 r8 review P3).
 *
 * Law (lead ruling 2026-11-30, next/README.md "Portable snapshots through the owner"): the step-down
 * is kept, on one condition: the next call on that connection fails with `OwnerUnreachableError`
 * (`MINNOW_OWNER_UNREACHABLE`), and a reconnect starts a new owner over whichever database is live
 * (here the old one, since nothing was published).
 *
 * Real host, connector and lease over the OPFS backend; a finite grant fills the governor at the
 * reopen so it cannot fit at once.
 */
import { expect, it, vi } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { SimLocks } from "../storage/sim-disk.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { Governor, type AdmitOptions, type Grant } from "../memory/governor.js";
import { openNativeOwnerEngine } from "../owner/native.js";
import { startOwnerHost } from "../owner/host.js";
import { ProtocolClient } from "../owner/client.js";
import { OwnerConnector } from "../owner/connector.js";
import type { StepDown } from "../owner/protocol.js";
import { FakeLockRegistry } from "./fake-locks.js";
import { createLowerer } from "../lower/create.js";
import { ScratchSpillService } from "../spill/scratch-spill.js";
import { snapshotOwner } from "./snapshot-owner-support.js";

it("a cancelled unpublished import steps down: the next call says to reconnect, and reconnecting opens the old database", async () => {
  const source = await snapshotOwner("OPFS", "source");
  const from = await source.current.connect();
  await from.query("create table t(v int)");
  await from.query("insert into t values(1)");
  const bytes = await from.exportSnapshot();
  await source.close();

  const backend = createOpfsBackend({
    name: "db",
    locks: new SimLocks(),
    directory: new MemoryOpfs().root,
  });
  const locks = new FakeLockRegistry();
  const governors: Governor[] = [];
  const hosts: Array<Promise<Awaited<ReturnType<typeof startOwnerHost>>>> = [];
  let released = 0;
  let armed = false;
  let filler: Grant | undefined;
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
      const opening = startOwnerHost(
        { ...init, t: "minnow:host" },
        {
          openFence: () => backend.acquire(),
          closeFence: async (fence) => {
            const result = await fence.release();
            released++;
            return result;
          },
          epochOf: (fence) => fence.epoch,
          open(fence) {
            const governor = new Governor(32 << 20);
            governors.push(governor);
            const admit = governor.admit.bind(governor);
            // Armed: the reopen's first admission finds the governor full of finite work.
            governor.admit = async (options: AdmitOptions) => {
              if (armed && options.label === "native owner startup" && filler === undefined)
                filler = await admit({
                  label: "finite",
                  minimumBytes:
                    governor.capBytes - governor.reserveBytes - governor.usedBytes - 2 ** 20,
                  spillable: false,
                });
              return admit(options);
            };
            return openNativeOwnerEngine({
              lease: fence,
              backend,
              governor,
              planner: createLowerer(),
            });
          },
        },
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
    const next = await client.query("select v from t").then(
      (result) => result.rows(),
      (error: unknown) => error as { code?: string; effect?: string; message?: string },
    );
    armed = false;
    // The caller's own reason: nothing was published.
    expect(outcome).toBe(reason);
    // The next call is typed and says to reconnect.
    expect((next as { code?: string }).code).toBe("MINNOW_OWNER_UNREACHABLE");
    expect((next as { message?: string }).message).toMatch(/reconnect/);
    // The owner stepped down and released its lease, with no manual close.
    await vi.waitFor(() => expect(released).toBeGreaterThanOrEqual(1), { timeout: 5000 });
    expect(filler?.held ?? 0).toBeGreaterThan(0);
    filler?.close();
    // Reconnecting starts a new owner over the old database, which takes writes.
    await connector.start();
    expect(hosts.length).toBeGreaterThan(1);
    expect((await client.query("select v from t")).rows()).toEqual([[-1]]);
    await client.query("insert into t values(-2)");
    expect((await client.query("select v from t order by v")).rows()).toEqual([[-2], [-1]]);
  } finally {
    armed = false;
    filler?.close();
    vi.restoreAllMocks();
    connector.close();
    client.close();
    for (const host of hosts) await (await host).stop("closing", true);
    expect(governors.map((governor) => governor.usedBytes)).toEqual(governors.map(() => 0));
  }
}, 30_000);
