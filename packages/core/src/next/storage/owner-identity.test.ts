/** Native fencing identities are monotonic and name their exact authority, never only an epoch. */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach, OWNER_IDENTITY_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { DURABLE_READER_VERSION, DURABLE_WRITER_VERSION } from "../durable-format.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { OwnershipLostError, StoreCorruptionError, StoreLockedError } from "./contract.js";
import {
  decodeOwnerIdentity,
  encodeOwnerIdentity,
  identityOwnerName,
  identityFromNames,
  identityGateName,
  nextIdentity,
  requireIdentity,
  storedIdentity,
  withExclusiveDeleteLock,
} from "./owner-identity.js";

const reach = createReach("durable owner identity", OWNER_IDENTITY_REACH);
afterAll(() => reach.assertReached());

for (const seed of seedsFor("native-owner-identity", [0xb2cf, 0xb2d0]))
  it(`round trips exact counters and rejects a different expected authority seed ${String(seed)}`, () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: Number.MAX_SAFE_INTEGER - 1024 }),
        fc.integer({ min: 0, max: 1024 }),
        fc.string(),
        (epoch, extra, name) => {
          reach.beginHistory();
          const identity = {
            epoch,
            generation: epoch + extra,
            reader: DURABLE_READER_VERSION,
            writer: DURABLE_WRITER_VERSION,
          };
          const bytes = encodeOwnerIdentity(identity),
            decoded = decodeOwnerIdentity(bytes),
            view = new DataView(bytes.buffer);
          expect(bytes.length).toBe(40);
          expect(view.getUint32(12, true)).toBe(xxHash32(bytes, 0, 0, 12));
          expect(view.getUint32(36, true)).toBe(xxHash32(bytes, 0, 0, 36));
          expect(view.getUint32(32, true)).toBe(0);
          expect(decoded).toEqual(identity);
          reach.reach(view.getUint32(8, true) === 0 ? "single-word epoch" : "multi-word epoch");
          reach.reach("both checksums and zero reserved");
          if (decoded === null) throw new Error("missing identity");
          expect(encodeOwnerIdentity(decoded)).toEqual(bytes);
          requireIdentity(decoded, identity);
          for (const field of ["epoch", "generation", "reader", "writer"] as const) {
            const wrong = { ...identity, [field]: identity[field] + 1 };
            expect(() => requireIdentity(wrong, identity)).toThrow(OwnershipLostError);
            expect(identityOwnerName(name, wrong)).not.toBe(identityOwnerName(name, identity));
            reach.reach("all identity fields affect authority");
          }
          const provisional = { ...identity, generation: epoch + 1 },
            winner = { ...identity, epoch: epoch + 1, generation: epoch + 1 };
          const provisionalKey = identityOwnerName(name, provisional),
            winnerKey = identityOwnerName(name, winner);
          for (const order of [
            [provisionalKey, winnerKey],
            [winnerKey, provisionalKey],
          ])
            expect(identityFromNames(name, order)).toEqual(winner);
          reach.reach("hint ties use higher epoch");
          expect(identityGateName(name, identity)).not.toBe(identityOwnerName(name, identity));
          expect(identityOwnerName(`${name}:1`, identity)).not.toBe(
            identityOwnerName(name, identity),
          );
          if (identity.generation < Number.MAX_SAFE_INTEGER) {
            expect(nextIdentity(identity, false)).toEqual({
              ...identity,
              generation: identity.generation + 1,
            });
            reach.reach("same epoch recovery");
            reach.reach("takeover advances epoch");
            expect(nextIdentity(identity, true)).toEqual({
              ...identity,
              epoch: epoch + 1,
              generation: identity.generation + 1,
            });
          }
        },
      ),
      {
        seed,
        numRuns: 32,
        examples: [
          [1, 0, ":"],
          [2 ** 32 + 17, 65, "minnow-owner:9:"],
        ],
      },
    );
  });

it("refuses exhausted generations rather than wrapping or reusing an owner name", () => {
  for (const epoch of [1, Number.MAX_SAFE_INTEGER]) {
    const identity = {
      epoch,
      generation: Number.MAX_SAFE_INTEGER,
      reader: DURABLE_READER_VERSION,
      writer: DURABLE_WRITER_VERSION,
    };
    for (const takeover of [false, true])
      expect(() => nextIdentity(identity, takeover)).toThrow(StoreCorruptionError);
  }
});

it("refuses either future capability with the unsupported-format type", () => {
  for (const offset of [24, 28]) {
    const bytes = encodeOwnerIdentity({
      epoch: 1,
      generation: 1,
      reader: DURABLE_READER_VERSION,
      writer: DURABLE_WRITER_VERSION,
    });
    const view = new DataView(bytes.buffer);
    view.setUint32(offset, view.getUint32(offset, true) + 1, true);
    view.setUint32(36, xxHash32(bytes, 0, 0, 36), true);
    expect(() => decodeOwnerIdentity(bytes)).toThrow(
      expect.objectContaining({ code: "MINNOW_FORMAT_UNSUPPORTED" }),
    );
    for (const extra of [0, 1, 8]) {
      const extended = new Uint8Array(bytes.length + extra);
      extended.set(bytes);
      expect(() => storedIdentity(extended.buffer)).toThrow(
        expect.objectContaining({ code: "MINNOW_FORMAT_UNSUPPORTED" }),
      );
    }
  }
});

/**
 * A fence record's reader/writer capability outside the range this build opens (older or newer)
 * is another version's format, checked before anything else in the record; counters and reserved
 * bits are damage only under a supported capability.
 */
it("refuses an out-of-range capability as unsupported format and damage as corruption", () => {
  const identity = {
    epoch: 3,
    generation: 4,
    reader: DURABLE_READER_VERSION,
    writer: DURABLE_WRITER_VERSION,
  };
  const sealed = (edit: (view: DataView) => void): Uint8Array => {
    const bytes = encodeOwnerIdentity(identity),
      view = new DataView(bytes.buffer);
    edit(view);
    view.setUint32(12, xxHash32(bytes, 0, 0, 12), true);
    view.setUint32(36, xxHash32(bytes, 0, 0, 36), true);
    return bytes;
  };
  const refusals = (bytes: Uint8Array) => [
    () => decodeOwnerIdentity(bytes),
    () => storedIdentity(bytes.slice().buffer),
  ];
  for (const offset of [24, 28]) {
    const current = offset === 24 ? DURABLE_READER_VERSION : DURABLE_WRITER_VERSION;
    for (const value of [0, 1, current - 1, current + 1, 0xffffffff]) {
      for (const malformedCounters of [false, true]) {
        const bytes = sealed((view) => {
          view.setUint32(offset, value, true);
          if (malformedCounters) view.setUint32(4, 0, true); // epoch 0
        });
        for (const refuse of refusals(bytes))
          expect(refuse, `${String(offset)}=${String(value)}`).toThrow(
            expect.objectContaining({
              name: "DurableFormatError",
              code: "MINNOW_FORMAT_UNSUPPORTED",
            }),
          );
      }
    }
  }
  for (const [what, edit] of [
    ["epoch 0", (view: DataView) => view.setUint32(4, 0, true)],
    ["generation below epoch", (view: DataView) => view.setUint32(16, 2, true)],
    ["epoch high reserved bit", (view: DataView) => view.setUint32(8, 1 << 21, true)],
    ["generation high reserved bit", (view: DataView) => view.setUint32(20, 1 << 21, true)],
    ["reserved word", (view: DataView) => view.setUint32(32, 1, true)],
  ] as const)
    for (const refuse of refusals(sealed(edit))) expect(refuse, what).toThrow(StoreCorruptionError);
  // A failed checksum is a torn slot (recoverable from its sibling), never a format statement.
  const torn = encodeOwnerIdentity(identity);
  new DataView(torn.buffer).setUint32(24, DURABLE_READER_VERSION + 1, true);
  expect(decodeOwnerIdentity(torn)).toBeNull();
});

it("withExclusiveDeleteLock throws StoreLockedError when the database is open", async () => {
  const busyLocks = {
    request: async (
      _name: string,
      options: { ifAvailable?: boolean; signal?: AbortSignal },
      callback: (lock: unknown) => Promise<void>,
    ) => {
      if (options.ifAvailable === true) {
        await callback(null);
        return;
      }
      await new Promise<void>((_resolve, reject) => {
        options.signal?.addEventListener("abort", () => {
          const reason: unknown = options.signal?.reason;
          reject(reason instanceof Error ? reason : new Error(String(reason)));
        });
      });
    },
  };
  let caughtImmediate: unknown;
  try {
    await withExclusiveDeleteLock("app", { locks: busyLocks, inUseTimeoutMs: 0 }, async () =>
      Promise.resolve(),
    );
  } catch (error) {
    caughtImmediate = error;
  }
  expect(caughtImmediate).toBeInstanceOf(StoreLockedError);
  expect(caughtImmediate).toMatchObject({
    code: "MINNOW_STORE_LOCKED",
    storeName: "app",
    waitedMs: 0,
  });

  let caughtTimedOut: unknown;
  try {
    await withExclusiveDeleteLock("app", { locks: busyLocks, inUseTimeoutMs: 15 }, async () =>
      Promise.resolve(),
    );
  } catch (error) {
    caughtTimedOut = error;
  }
  expect(caughtTimedOut).toBeInstanceOf(StoreLockedError);
  expect(caughtTimedOut).toMatchObject({
    code: "MINNOW_STORE_LOCKED",
    storeName: "app",
    waitedMs: 15,
  });
});
