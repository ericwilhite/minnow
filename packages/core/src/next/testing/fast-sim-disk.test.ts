/** `FastSimDisk` is `SimDisk` with fewer copies: the same bytes, steps and power losses. */
import { expect, it } from "vitest";
import { createReach, FAST_SIM_DISK_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { powerLossImage } from "../write/test-support.js";
import { FastSimDisk } from "../storage/fast-sim-disk.test-support.js";
import { SimDisk, type SimFile } from "../storage/sim-disk.js";

const NAMES = ["log", "data"] as const;

/** Everything a test may read of a disk. */
const state = (disk: SimDisk) => ({
  steps: disk.steps,
  files: [...disk.files].map(([name, file]) => ({
    name,
    current: Buffer.from(file.current).toString("hex"),
    durable: Buffer.from(file.durable).toString("hex"),
    pending: file.pending.map((operation) =>
      operation.kind === "write"
        ? { at: operation.at, bytes: Buffer.from(operation.bytes).toString("hex") }
        : { size: operation.size },
    ),
  })),
});

for (const seed of seedsFor("next-fast-sim-disk", [0xfa57, 0xfa58, 0xfa59]))
  it(`leaves what the plain disk leaves (seed ${String(seed)})`, () => {
    const reach = createReach("fast simulated disk", FAST_SIM_DISK_REACH);
    const random = mulberry32(seed);
    const pick = (n: number): number => Math.floor(random() * n);
    for (let history = 0; history < 60; history++) {
      reach.beginHistory();
      const plain = new SimDisk({ seed: history }),
        fast = new FastSimDisk({ seed: history });
      if (pick(3) === 0) {
        // A file that is already on disk: written and flushed here, given as one image there.
        const bytes = Uint8Array.from({ length: 1 + pick(3000) }, () => pick(256));
        const writer = plain.open("log", true);
        writer.write(bytes, { at: 0 });
        writer.flush();
        writer.close();
        plain.steps = 0;
        fast.seedFile("log", bytes, pick(2) * 4096);
        reach.reach("seeded file");
      }
      const open = (disk: SimDisk): Map<string, SimFile> =>
        new Map(NAMES.map((name) => [name, disk.open(name, true)]));
      let files = [open(plain), open(fast)] as const;
      const steps = 10 + pick(60);
      const lossAt = pick(2) === 0 ? pick(steps) : -1;
      for (let step = 0; step < steps; step++) {
        const name = NAMES[pick(2)] ?? "log";
        const [a, b] = [files[0].get(name), files[1].get(name)];
        if (a === undefined || b === undefined) throw new Error("Missing file");
        const size = a.getSize();
        const kind = pick(10);
        if (step === lossAt) {
          // A copy of the disk loses its power first: the disk itself goes on as it was.
          const image = state(powerLossImage(plain));
          expect(state(powerLossImage(fast))).toEqual(image);
          const forked = FastSimDisk.crashedFrom(fast.snapshotPreCrash(), 0x86);
          expect(state(forked).files).toEqual(image.files);
          const live = fast.snapshotPreCrash();
          plain.powerLoss();
          fast.powerLoss();
          const again = FastSimDisk.crashedFrom(live, history);
          expect(state(again).files).toEqual(state(fast).files);
          files = [open(plain), open(fast)] as const;
          reach.reach("power loss");
        } else if (kind === 0) {
          const to = pick(2) === 0 ? pick(size + 1) : size + pick(3000);
          a.truncate(to);
          b.truncate(to);
          reach.reach(to < size ? "cut" : "grown");
        } else if (kind <= 2) {
          a.flush();
          b.flush();
          reach.reach("flush");
        } else {
          const at = kind <= 5 ? size : kind === 6 ? size + pick(700) : pick(size + 1);
          const bytes = Uint8Array.from({ length: 1 + pick(kind === 9 ? 5000 : 300) }, () =>
            pick(256),
          );
          expect(b.write(bytes, { at })).toBe(a.write(bytes, { at }));
          reach.reach(at === size ? "append" : at > size ? "write past the end" : "overwrite");
          // The caller's buffer is its own again.
          if (step < lossAt || lossAt < 0) bytes.fill(0);
        }
        const at = pick(size + 1),
          length = pick(2000);
        const read = files.map((one) => {
          const into = new Uint8Array(length);
          const count = one.get(name)?.read(into, { at });
          return { count, bytes: Buffer.from(into).toString("hex") };
        });
        expect(read[1]).toEqual(read[0]);
      }
      if (lossAt < 0) expect(state(fast)).toEqual(state(plain));
      else
        expect(state(fast).files.map(({ current }) => current)).toEqual(
          state(plain).files.map(({ current }) => current),
        );
    }
    reach.assertReached();
  });
