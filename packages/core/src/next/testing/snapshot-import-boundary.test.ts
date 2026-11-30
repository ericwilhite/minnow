/**
 * An import's reopen at the edge of what fits (#71 r6 P1, the review's import-boundary probe):
 * the write owner minimum's precheck and its bound count the import's funding, which the import
 * still holds while it reopens.
 *
 * Law (memory/README.md "Holder inventory"; GOVERNOR-WAIT-POLICY point 5): a request that could
 * never fit beside what its caller keeps is refused with 53200 at once, never left waiting. So at
 * an ordinary capacity just below the reopen's need it is refused (the owner steps down, and a
 * fresh open sees the published snapshot), with or without a cancellation as the minimum is
 * decided, and the 53200 says the snapshot was published; at its need it reopens. Nothing stalls,
 * and the governor drains to zero. Cancelled before publication at a cap the old database fits by
 * 512 bytes, the same synchronous refusal answers with the caller's own reason, and the old data
 * stays (#71 r8 review P1, the reviewer's unpublished hard-cap case).
 *
 * The need is read from the build (`WriteCredits.observeComplete` at a generous cap), so the probe
 * follows the engine's constants: the review's archive (33 tables) into an existing OPFS-shim
 * database.
 */
import { afterEach, expect, it, vi } from "vitest";
import { createLowerer } from "../lower/create.js";
import { Governor } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { openNativeOwnerEngine } from "../owner/native.js";
import { OwnerServer } from "../owner/server.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { SimLocks } from "../storage/sim-disk.js";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { ScratchSpillService } from "../spill/scratch-spill.js";
import { WriteCredits } from "../write/credits.js";
import { snapshotOwner } from "./snapshot-owner-support.js";

afterEach(() => {
  vi.restoreAllMocks();
  WriteCredits.observeComplete = null;
  Governor.stallAfterMs = null;
});

let archive: Uint8Array | undefined;
async function source(): Promise<Uint8Array> {
  if (archive !== undefined) return archive;
  const owner = await snapshotOwner("OPFS", "source");
  const from = await owner.current.connect();
  await from.query("CREATE TABLE t (id INT)");
  await from.query("INSERT INTO t VALUES (1)");
  for (let i = 0; i < 32; i++) await from.query(`CREATE TABLE extra_${String(i)} (v INT)`);
  archive = await from.exportSnapshot();
  await owner.close();
  return archive;
}

/** Imports into an existing database at `cap`; returns the outcome and the reopen's precheck. */
async function importAt(cap: number, cancel: boolean) {
  const bytes = await source();
  const backend = createOpfsBackend({
    name: "target",
    directory: new MemoryOpfs().root,
    locks: new SimLocks(),
  });
  const first = await backend.acquire();
  const initial = await openNativeOwnerEngine({
    governor: new Governor(64 << 20),
    backend,
    lease: first,
    planner: createLowerer(),
  });
  await initial.close();
  await first.release();
  const g = new Governor(cap);
  const lease = await backend.acquire();
  const engine = await openNativeOwnerEngine({
    governor: g,
    backend,
    lease,
    planner: createLowerer(),
  });
  let fatal: unknown = null;
  const server = new OwnerServer(engine, {
    ownerId: "target",
    epoch: lease.epoch,
    build: "test",
    onFatal: (error) => {
      fatal = error;
    },
  });
  const ports = new MessageChannel(),
    client = new ProtocolClient();
  server.accept(ports.port1);
  await client.connect(ports.port2);
  Governor.stallAfterMs = 1_000;
  const stop = new AbortController();
  // The reopen's minimum, as its precheck decides it.
  const steps: number[] = [];
  WriteCredits.observeComplete = (step) => {
    if (step.label !== "write owner minimum") return;
    steps.push(step.complete);
    if (cancel) setImmediate(() => stop.abort(new Error("cancelled by the caller")));
  };
  let outcome = "imported",
    message = "";
  try {
    await client.importSnapshot(bytes, { signal: stop.signal }).catch((error: unknown) => {
      outcome = String((error as { sqlState?: string }).sqlState ?? error);
      message = (error as Error).message;
    });
  } finally {
    Governor.stallAfterMs = null;
    WriteCredits.observeComplete = null;
    client.close();
    const close = server.quiesce("closing");
    await close.drained;
    close.finish();
    await engine.close();
    ports.port1.close();
    ports.port2.close();
    await lease.release();
  }
  const used = g.usedBytes;
  // A fresh owner sees the published snapshot.
  const next = await backend.acquire(),
    nextGovernor = new Governor(64 << 20);
  const recovered = await openNativeOwnerEngine({
    governor: nextGovernor,
    backend,
    lease: next,
    planner: createLowerer(),
  });
  const nextServer = new OwnerServer(recovered, {
    ownerId: "recovered",
    epoch: next.epoch,
    build: "test",
  });
  const nextPorts = new MessageChannel(),
    reader = new ProtocolClient();
  nextServer.accept(nextPorts.port1);
  let rows: unknown;
  try {
    await reader.connect(nextPorts.port2);
    rows = (await reader.query("SELECT id FROM t")).rows();
  } finally {
    reader.close();
    const close = nextServer.quiesce("closing");
    await close.drained;
    close.finish();
    await recovered.close();
    nextPorts.port1.close();
    nextPorts.port2.close();
    await next.release();
  }
  return {
    outcome,
    message,
    fatal: String((fatal as Error | null)?.name ?? fatal),
    precheck: steps.at(-1) ?? 0,
    used,
    rows,
    recoveredUsed: nextGovernor.usedBytes,
  };
}

/** A cap whose ordinary capacity (cap − cap/8) is `ordinary`, give or take a byte. */
const capFor = (ordinary: number) => Math.ceil((ordinary * 8) / 7);

it("refuses a reopen just short of the import's funding at once, and reopens at its need", async () => {
  // The reopen's need with the import's funding counted, at a generous cap.
  const roomy = await importAt(64 << 20, false);
  expect(roomy.outcome).toBe("imported");
  const need = roomy.precheck;
  expect(need).toBeGreaterThan(0);
  // 512 bytes short of the need (the review's case: above what was counted without the 1,024
  // byte transport): refused at once, with or without a cancellation, never a stall.
  for (const cancel of [false, true]) {
    const short = await importAt(capFor(need - 512), cancel);
    expect(short.outcome, `cancel ${String(cancel)}`).toBe("53200");
    // Refused at once by the precheck after publication: classified by what the store holds,
    // so the 53200 says the snapshot was published (#71 r8 review P1, native.ts:255).
    expect(short.message, `cancel ${String(cancel)}`).toMatch(/published/);
    expect(short.fatal, `cancel ${String(cancel)}`).not.toBe("GovernorStallError");
    expect(short.used).toBe(0);
    expect(short.rows).toEqual([[1]]);
    expect(short.recoveredUsed).toBe(0);
  }
  // At its need (and 1,536 bytes above it, the review's control): it reopens.
  for (const above of [0, 1536]) {
    const fits = await importAt(capFor(need + above), false);
    expect(fits.outcome, `+${String(above)}`).toBe("imported");
    expect(fits.used).toBe(0);
    expect(fits.rows).toEqual([[1]]);
  }
}, 60_000);

/** An owner over `backend` at `cap`, served to one protocol client. */
async function serve(backend: ReturnType<typeof createOpfsBackend>, cap: number) {
  const g = new Governor(cap);
  const lease = await backend.acquire();
  const engine = await openNativeOwnerEngine({
    backend,
    lease,
    governor: g,
    planner: createLowerer(),
  });
  const client = new ProtocolClient();
  const server = new OwnerServer(engine, { ownerId: "owner", build: "test", epoch: lease.epoch });
  const ports = new MessageChannel();
  server.accept(ports.port1);
  await client.connect(ports.port2);
  return {
    client,
    close: async () => {
      client.close();
      const end = server.quiesce("closing");
      await end.drained;
      end.finish();
      await engine.close();
      ports.port1.close();
      ports.port2.close();
      await lease.release();
      expect(g.usedBytes).toBe(0);
    },
  };
}

it("answers a cancellation before publication with the caller's reason when the reopen's precheck refuses", async () => {
  const bytes = await source();
  const backend = createOpfsBackend({
    name: "target",
    directory: new MemoryOpfs().root,
    locks: new SimLocks(),
  });
  const old = await serve(backend, 64 << 20);
  await old.client.query("CREATE TABLE t (id INT)");
  await old.client.query("INSERT INTO t VALUES (-1)");
  await old.close();
  // The old database's own reopen need, read at a generous cap.
  let need = 0;
  WriteCredits.observeComplete = (step) => {
    if (step.label === "write owner minimum") need = step.complete;
  };
  const measure = await serve(backend, 64 << 20);
  await measure.close();
  expect(need).toBeGreaterThan(0);
  // It fits by 512 bytes; the import's 1,024-byte transport header, held through the reopen,
  // does not: the precheck refuses at once.
  const target = await serve(backend, capFor(need + 512));
  const stop = new AbortController();
  const reason = new Error("cancelled before publication");
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its receiver below.
  const sweep = ScratchSpillService.prototype.sweep;
  vi.spyOn(ScratchSpillService.prototype, "sweep").mockImplementationOnce(async function (
    this: ScratchSpillService,
  ) {
    stop.abort(reason);
    for (let i = 0; i < 8; i++) await new Promise<void>((resolve) => setImmediate(resolve));
    await sweep.call(this);
  });
  const outcome = await target.client.importSnapshot(bytes, { signal: stop.signal }).then(
    () => "imported" as const,
    (error: unknown) => error,
  );
  await target.close();
  const fresh = await serve(backend, capFor(need + 512));
  const rows = (await fresh.client.query("SELECT id FROM t")).rows();
  await fresh.close();
  expect(outcome).toBe(reason);
  expect(rows).toEqual([[-1]]);
}, 60_000);
