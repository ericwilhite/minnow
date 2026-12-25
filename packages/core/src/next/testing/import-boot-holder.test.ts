/**
 * Shipped `openOwner` (`owner/native-boot.ts`) holder-chain coverage for snapshot import.
 *
 * Law (memory/README.md "Holder inventory"): every site that holds credit while waiting for
 * another grant is holder growth (`holdsCredit`), served in `#holders` ahead of `#session` and
 * `#admissions`, and validated by `Governor.#checkHolder`.
 *
 * Why a client SQL statement cannot meet the import through `OwnerServer`:
 * `OwnerServer.reserveReplacement` (`owner/server.ts`) drains all active connections, in-flight
 * requests, and live queries before invoking `operations.import`, and `replacementAllows` rejects
 * non-import client requests with `SnapshotHandleError` while `#restorer !== null`.
 *
 * At the `owner.governor` level, however, omitting `holdsCredit` leaves `"snapshot publication
 * check"`, `reopen`'s `"owner startup"` and the in-memory backend's `"in-memory snapshot scratch"`
 * in `#session` instead of `#holders`: while any holder-tier waiter is queued in `#holders` waiting
 * for the import's grants, `#drain` never reaches `#serveStatements()` and `#breakKnots` refuses
 * the import's own admission with `MemoryAdmissionError`. With `holdsCredit`, each enters
 * `#holders` and is served immediately.
 */
import { describe, expect, it } from "vitest";
import { MemoryOpfs } from "../../testing/opfs-shim.js";
import { holderChain, type AdmitOptions, type Grant } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { openOwner } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { SimLocks } from "../storage/sim-disk.js";

const MIB = 2 ** 20;

async function makeArchive(): Promise<Uint8Array> {
  const backend = createOpfsBackend({
    name: "src",
    locks: new SimLocks(),
    directory: new MemoryOpfs().root,
  });
  const owner = await openOwner({ backend, memoryLimitBytes: 64 * MIB });
  const pair = new MessageChannel();
  const client = new ProtocolClient();
  owner.accept(pair.port1);
  try {
    await client.connect(pair.port2);
    await client.query("CREATE TABLE t(v INT)");
    await client.query("INSERT INTO t VALUES (1)");
    return await client.exportSnapshot();
  } finally {
    client.close();
    pair.port1.close();
    pair.port2.close();
    await owner.close();
  }
}

describe("shipped openOwner snapshot import holder chains", () => {
  it.each(["snapshot publication check", "owner startup", "in-memory snapshot scratch"] as const)(
    "serves %s in #holders when a queued holder waits for the import's grants",
    async (targetLabel) => {
      const bytes = await makeArchive();
      const backend =
        targetLabel === "in-memory snapshot scratch"
          ? new MemoryBackend()
          : createOpfsBackend({
              name: "dst",
              locks: new SimLocks(),
              directory: new MemoryOpfs().root,
            });
      const owner = await openOwner({ backend, memoryLimitBytes: 64 * MIB });
      const pair = new MessageChannel();
      const client = new ProtocolClient();
      owner.accept(pair.port1);
      const g = owner.governor;
      const admit = g.admit.bind(g);
      let sawTarget = false;
      let watchdogFired = false;
      let peerDone: Promise<unknown> | undefined;
      const stop = new AbortController();
      const reason = new Error("watchdog withdrew peer holder");

      try {
        await client.connect(pair.port2);
        await client.query("CREATE TABLE t(v INT)");
        await client.query("INSERT INTO t VALUES (-1)");

        g.admit = async (options: AdmitOptions): Promise<Grant> => {
          if (options.label === targetLabel && !sawTarget) {
            sawTarget = true;
            // Queue a holder-tier waiter that needs the import's own grants to fit.
            // Without `holdsCredit`, `targetLabel` enters `#admissions`/`#session`, which `#drain`
            // never reaches while `#holders` is non-empty -> `#breakKnots` refuses it with
            // `MemoryAdmissionError`. With `holdsCredit`, `targetLabel` enters `#holders` and is
            // served immediately while the peer waits.
            const chain = holderChain(g, "peer holder");
            const seed = await admit({
              label: "peer holder seed",
              minimumBytes: 1024,
              spillable: false,
            });
            peerDone = admit({
              label: "peer holder waiting for import",
              minimumBytes: g.usableCapacity(false) - seed.held,
              spillable: false,
              holdsCredit: chain,
              holdings: () => ({ grants: [seed] }),
              signal: stop.signal,
            })
              .then(
                (grant) => {
                  grant.close();
                },
                () => undefined,
              )
              .finally(() => {
                seed.close();
                chain.close();
              });
            const timer = setTimeout(() => {
              watchdogFired = true;
              stop.abort(reason);
            }, 250);
            try {
              return await admit(options);
            } finally {
              clearTimeout(timer);
              stop.abort(reason);
            }
          }
          return admit(options);
        };

        await client.importSnapshot(bytes);
        await peerDone;
        const readerPair = new MessageChannel();
        const reader = new ProtocolClient();
        owner.accept(readerPair.port1);
        try {
          await reader.connect(readerPair.port2);
          expect((await reader.query("SELECT v FROM t")).rows()).toEqual([[1]]);
        } finally {
          reader.close();
          readerPair.port1.close();
          readerPair.port2.close();
        }
      } finally {
        stop.abort(reason);
        client.close();
        pair.port1.close();
        pair.port2.close();
        await owner.close();
      }

      expect(sawTarget).toBe(true);
      expect(watchdogFired, `${targetLabel} stalled behind queued holder`).toBe(false);
      expect(g.usedBytes).toBe(0);
    },
  );
});
