/** Byte ownership and suspended/cancelled handle histories over real MessageChannels.
 * Native format semantics live in snapshot-owner.test.ts; this isolates transport ownership.
 *
 * Law: owner/snapshot-api.ts, "One acknowledged chunk at a time", each a message and its answer,
 * within the transport's credit of `SNAPSHOT_TRANSFER_BYTES`. However small the pieces the native
 * writer hands over (it writes a header and each value on its own), every chunk but the last holds
 * at least `SNAPSHOT_GATHER_BYTES`, the bytes arrive in order and whole, the gathering buffer and
 * the copy made of it fit that credit together, and an export that fails never ends as a complete
 * archive. */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import type { Grant } from "../memory/governor.js";
import { seededExamples, seedsFor } from "../../testing/seeds.js";
import { createReach, SNAPSHOT_TRANSPORT_REACH } from "../../testing/reach.js";
import { OwnerServer, type ServerPort } from "../owner/server.js";
import { ProtocolClient } from "../owner/client.js";
import type { SnapshotSink } from "../format/snapshot.js";
import { SNAPSHOT_TRANSFER_BYTES } from "../owner/snapshot-api.js";
import { SNAPSHOT_GATHER_BYTES } from "../owner/snapshot-connection.js";
import { harness } from "./owner-harness.js";

function equalBytes(a: Uint8Array, b: Uint8Array | undefined): void {
  if (b === undefined) throw new Error("Source was not initialized");
  let same = a.length === b.length;
  for (let i = 0; same && i < a.length; i++) same = a[i] === b[i];
  expect(same).toBe(true);
}

const transportSeeds = seedsFor("next-snapshot-transport", [0xb2e7, 0xb2e8]);
const transportReach = createReach("snapshot transport", SNAPSHOT_TRANSPORT_REACH);
afterAll(() => {
  transportReach.assertReached();
});
for (const seed of transportSeeds)
  it(`dedicated bounded archive chunks and handle cleanup ${String(seed)}`, async () => {
    const reach = transportReach;
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 1, max: 3 * SNAPSHOT_TRANSFER_BYTES + 31 }),
        fc.constantFrom("all", "break", "cancel", "reconnect", "owner change", "failure"),
        // The writer's pieces, taken in turn: small ones, and ones on either side of a chunk.
        fc.array(
          fc.oneof(
            fc.integer({ min: 512, max: 20_000 }),
            fc.integer({ min: SNAPSHOT_GATHER_BYTES - 9, max: SNAPSHOT_GATHER_BYTES + 9 }),
            fc.integer({ min: SNAPSHOT_TRANSFER_BYTES - 9, max: SNAPSHOT_TRANSFER_BYTES + 9 }),
            fc.constant(Number.POSITIVE_INFINITY),
          ),
          { minLength: 1, maxLength: 4 },
        ),
        async (length, mode, pieces) => {
          reach.beginHistory();
          const h = harness(),
            ports: MessagePort[] = [],
            servers: OwnerServer[] = [];
          let borrowed: Uint8Array | undefined, signalClose!: () => void;
          // What the sink is handed: overwritten once each write returns, as the native writer's
          // buffers are.
          let scratch: Uint8Array | undefined,
            gathering = false,
            writes = 0;
          const closed = new Promise<void>((resolve) => {
            signalClose = resolve;
          });
          let transfers = 0;
          let transport: Grant | undefined;
          const admit = h.governor.admitGroup.bind(h.governor);
          const admission = vi
            .spyOn(h.governor, "admitGroup")
            .mockImplementation(async (options) => {
              const grants = await admit(options);
              transport = grants.find((grant) => grant.label === "snapshot transport");
              return grants;
            });
          // Explicitly invoked with .call(this) below, preserving the native receiver.
          // eslint-disable-next-line @typescript-eslint/unbound-method
          const slice = Uint8Array.prototype.slice;
          const allocation = vi.spyOn(Uint8Array.prototype, "slice").mockImplementation(function (
            this: Uint8Array,
            start,
            end,
          ) {
            const copy = slice.call(this, start, end);
            if (this.buffer === scratch?.buffer) {
              expect(transport?.allocated).toBeGreaterThanOrEqual((1 << 20) + 1024);
              reach.reach("precharged transfer copies");
            } else if (gathering && this.byteLength === SNAPSHOT_GATHER_BYTES) {
              expect(this.byteLength + copy.byteLength).toBeLessThanOrEqual(
                SNAPSHOT_TRANSFER_BYTES,
              );
              expect(transport?.allocated).toBeGreaterThanOrEqual(SNAPSHOT_TRANSFER_BYTES);
              reach.reach("last gathered chunk cut to its length");
            }
            return copy;
          });

          const operations = {
            governor: h.governor,
            importGrants: [],
            exportMinimumBytes: length + 64,
            async export(sink: SnapshotSink, signal: AbortSignal, grant: Grant) {
              signal.throwIfAborted();
              try {
                expect(grant.allocate(length + 64)).toBe(true);
                borrowed = Uint8Array.from({ length }, (_, n) => (n * 31 + length) & 255);
                scratch = new Uint8Array(length);
                gathering = true;
                for (let at = 0; at < length; writes++) {
                  const size = pieces[writes % pieces.length] ?? length;
                  const piece = scratch.subarray(at, Math.min(length, at + size));
                  piece.set(borrowed.subarray(at, at + piece.length));
                  at += piece.length;
                  await sink.write(piece);
                  piece.fill(0xee);
                }
                if (mode === "failure") throw new Error("The export broke at its end");
              } finally {
                grant.free(length + 64);
                signalClose();
              }
            },
            import: async () => {
              throw new Error("Not used by this ownership law");
            },
          };
          const server = (epoch: number) => {
            const server = new OwnerServer(h.engine, {
              ownerId: `transport-${String(epoch)}`,
              epoch,
              build: "test",
              snapshots: operations,
            });
            servers.push(server);
            return server;
          };
          const firstServer = server(1);
          const port = (server: OwnerServer) => {
            const pair = new MessageChannel();
            ports.push(pair.port1, pair.port2);
            const wire: ServerPort = {
              get onmessage() {
                return pair.port1.onmessage;
              },
              set onmessage(value) {
                pair.port1.onmessage = value;
              },
              close: () => pair.port1.close(),
              postMessage(message, buffers) {
                const reply = message as { t: string; value?: unknown };
                if (reply.t === "value" && reply.value instanceof Uint8Array) {
                  expect(buffers).toHaveLength(1);
                  expect(buffers[0] === reply.value.buffer).toBe(true);
                  expect(reply.value.buffer === borrowed?.buffer).toBe(false);
                  expect(borrowed?.byteLength).toBe(length);
                  transfers++;
                }
                pair.port1.postMessage(message, buffers);
                if (reply.t === "value" && reply.value instanceof Uint8Array)
                  expect(reply.value.byteLength).toBe(0);
              },
            };
            server.accept(wire);
            return pair.port2;
          };
          const client = new ProtocolClient();
          try {
            expect(
              typeof client.exportSnapshotStream,
              "next/ snapshot API must be implemented",
            ).toBe("function");
            await client.connect(port(firstServer));
            const phases: string[] = [];
            const abort = new AbortController(),
              iterator = client.exportSnapshotStream({
                signal: abort.signal,
                onProgress: (p) => phases.push(p.phase),
              });
            const chunks: Uint8Array[] = [];
            if (mode === "failure") {
              // What came before the failure is a prefix; the end of an archive never comes.
              await expect(
                (async () => {
                  for await (const chunk of iterator) chunks.push(chunk);
                })(),
              ).rejects.toThrow("The export broke at its end");
              await closed;
              expect(phases.includes("done")).toBe(false);
              expect(client.hasPins).toBe(false);
              let at = 0;
              for (const chunk of chunks) {
                equalBytes(chunk, borrowed?.subarray(at, at + chunk.length));
                at += chunk.length;
              }
              // The bytes still gathered when it broke are not sent.
              expect(length - at).toBeLessThan(SNAPSHOT_GATHER_BYTES);
              reach.reach(mode);
              return;
            }
            const first = await iterator.next();
            expect(first.done).toBe(false);
            if (first.done) throw new Error("Missing snapshot chunk");
            const held = first.value;
            expect(held.byteOffset).toBe(0);
            expect(held.length).toBe(held.buffer.byteLength);
            expect(held.length).toBeGreaterThanOrEqual(Math.min(length, SNAPSHOT_GATHER_BYTES));
            equalBytes(held, borrowed?.subarray(0, held.length));
            // One write of it all is not gathered: it goes in chunks of the whole transfer size.
            if (pieces[0] === Number.POSITIVE_INFINITY) {
              expect(held.length).toBe(Math.min(length, SNAPSHOT_TRANSFER_BYTES));
              reach.reach(length > SNAPSHOT_TRANSFER_BYTES ? "split native write" : "single chunk");
            }
            if (mode === "all") {
              chunks.push(held);
              for await (const chunk of iterator) chunks.push(chunk);
              for (const chunk of chunks.slice(0, -1))
                expect(chunk.length).toBeGreaterThanOrEqual(SNAPSHOT_GATHER_BYTES);
              expect(transfers).toBe(chunks.length);
              if (writes > 20 && chunks.length > 1) reach.reach("many writes in a few chunks");
              const output = new Uint8Array(length);
              let at = 0;
              for (const chunk of chunks) {
                expect(chunk.length).toBeLessThanOrEqual(1 << 20);
                output.set(chunk, at);
                at += chunk.length;
              }
              expect(at).toBe(length);
              equalBytes(output, borrowed);
            } else if (mode === "break") await iterator.return();
            else if (mode === "cancel") {
              abort.abort();
              await closed;
              // A suspended generator need not advance for cancellation to release client liveness.
              await client.send({ t: "admin", op: "storageStats", args: [] }).promise;
              expect(client.hasPins).toBe(false);
              await iterator.return();
            } else {
              const nextServer = mode === "reconnect" ? firstServer : server(2);
              if (mode === "owner change") firstServer.stepDown("closing");
              await client.reconnect(port(nextServer));
              await expect(iterator.next()).rejects.toMatchObject({
                code: "MINNOW_SNAPSHOT_HANDLE",
              });
            }
            await closed;
            expect(phases.includes("done")).toBe(mode === "all");
            equalBytes(held, borrowed?.subarray(0, held.length));
            expect(borrowed?.byteLength).toBe(length);
            expect(transfers).toBeGreaterThan(0);
            reach.reach(mode);
            reach.reach("borrowed source never transferred");
            reach.reach("held output stays valid");
          } finally {
            allocation.mockRestore();
            admission.mockRestore();
            client.close();
            for (const server of servers) {
              const draining = server.quiesce("closing");
              await draining.drained;
              draining.finish();
            }
            await h.engine.close();
            for (const p of ports) p.close();
            expect(h.governor.usedBytes).toBe(0);
          }
        },
      ),
      seededExamples(seed, transportSeeds, 8, [
        [(1 << 20) + 31, "all", [Number.POSITIVE_INFINITY]],
        [1, "break", [Number.POSITIVE_INFINITY]],
        [17, "cancel", [Number.POSITIVE_INFINITY]],
        [33, "reconnect", [Number.POSITIVE_INFINITY]],
        [64, "owner change", [Number.POSITIVE_INFINITY]],
        [3 << 20, "all", [40, 9_000, 7]],
        [SNAPSHOT_TRANSFER_BYTES, "failure", [40, 9_000, 7]],
        [100, "failure", [40]],
      ]),
    );
  }, 180000);
