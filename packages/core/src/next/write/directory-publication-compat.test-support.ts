/** Copy-on-write packing transitions are atomic across all physical publication edges. Both
 * supported builds must refuse damaged pages and serialize competing ordinary openers.
 *
 * The campaign's histories are split across directory-publication-compat-1..4.test.ts so parallel
 * runners can share them; each file runs one slot of the seeds (both builds) and one transition's
 * competing-open and damage cases. Each records what it reached (testing/reach-union.ts), and
 * directory-publication-compat.reach.test.ts asserts the union against the declared reach. The
 * part files create the reach and draw the seeds (testing/directory-compat-seeds.test-support.ts):
 * next/ modules other than tests use the old code only as types (dependency-rules.test.ts). Every
 * seed, build, transition and edge runs exactly as the single file ran it. */
import { deepStrictEqual } from "node:assert/strict";
import { beforeAll, afterAll, expect, it } from "vitest";
import type { DIRECTORY_TRANSITION_REACH, Reach } from "../../testing/reach.js";
import { SimLocks, SimulatedCrash, type SimDiskOptions } from "../storage/sim-disk.js";
import { FastSimDisk } from "../storage/fast-sim-disk.test-support.js";
import { openDirectory, type DirectoryDb } from "./directory-compat-api.js";
import { DirectoryFiles } from "./directory-fixture-files.js";
import {
  directoryPeer,
  currentDirectoryRawFixture,
  type RawDirectoryImage,
} from "./directory-current.test-support.js";
import { decodeGroupPage, decodeGroupIndex } from "../format/manifest-codec.js";
import { partition } from "./directory-tails-test-support.js";
import { yieldTask } from "./merge.js";

/** How many files the campaign is split across. */
export const PARTS = 4;
/** The campaign's reach, as this file's part recorded it. */
let reach: Reach<(typeof DIRECTORY_TRANSITION_REACH)[number]>;
const transitions = ["packed normalization", "full carry", "partial edit", "shared carry"] as const;
const edges = [
  "page written",
  "index written",
  "data flushed",
  "root written",
  "root truncated",
  "root flushed",
] as const;
type Transition = (typeof transitions)[number];
const range = (n: number) => Array.from({ length: n }, (_, k) => k);
let old: Awaited<ReturnType<typeof directoryPeer>>;
let images: Record<Transition, RawDirectoryImage>;

function snapshotDirectoryFiles(files: DirectoryFiles): RawDirectoryImage {
  return {
    epoch: files.epoch,
    files: [...files.files].map(([name, c]) => [name, c.bytes.slice(0, c.size)] as const),
  };
}

function loadRawDirectoryFiles(image: RawDirectoryImage): DirectoryFiles {
  const disk = new DirectoryFiles();
  disk.epoch = image.epoch;
  for (const [name, bytes] of image.files) {
    disk.files.set(name, { bytes: bytes.slice(), size: bytes.length, holder: null });
  }
  return disk;
}

function fastSimulatedImage(image: RawDirectoryImage, options: SimDiskOptions = {}): FastSimDisk {
  const disk = new FastSimDisk(options);
  disk.epoch = image.epoch;
  for (const [name, bytes] of image.files) {
    disk.seedFile(name, bytes, name === "data" ? 256 * 1024 : 0);
  }
  disk.steps = image.files.length * 2;
  return disk;
}
/**
 * Defines part `part` (1..PARTS) of the campaign in the calling test file: the shared fixtures,
 * its slot of `seeds` (the campaign's whole list) for both builds, and the competing-open and
 * damage cases of its transition, all reaching into `recorded` (the file's recorded reach).
 */
export function directoryCompatPart(
  part: number,
  recorded: Reach<(typeof DIRECTORY_TRANSITION_REACH)[number]>,
  seeds: readonly number[],
): void {
  reach = recorded;
  useFixtures();
  const transition = transitions[part - 1];
  if (transition === undefined) throw new Error(`no part ${String(part)} of ${String(PARTS)}`);
  for (const seed of seeds.filter((_, i) => i % PARTS === part - 1)) interruptionCases(seed);
  competingOpenCases(transition);
  damageCases(transition);
}
/** The fixtures every part shares: the peer build and the four transitions' starting images. */
function useFixtures(): void {
  beforeAll(async () => {
    old = await directoryPeer();
    const empty = await currentDirectoryRawFixture("packed-0");
    const files = loadRawDirectoryFiles(empty),
      locks = new SimLocks();
    const db = await openDirectory(files, locks);
    await db.insert(range(7));
    await db.settle();
    await db.close();
    const shared = snapshotDirectoryFiles(files);
    const edited = await openDirectory(files, locks);
    await edited.delete(6);
    await edited.settle();
    await edited.close();
    images = {
      "packed normalization": await currentDirectoryRawFixture("packed-4099"),
      "full carry": await currentDirectoryRawFixture("packed-4095"),
      "partial edit": shared,
      "shared carry": snapshotDirectoryFiles(files),
    };
  }, 60_000);
  afterAll(async () => {
    await old.dispose();
  });
}
const values = (transition: Transition) =>
  transition === "packed normalization"
    ? range(4100)
    : transition === "full carry"
      ? range(4096)
      : transition === "partial edit"
        ? range(6)
        : [...range(6), 7];
async function change(db: DirectoryDb, transition: Transition) {
  if (transition === "partial edit") await db.delete(6);
  else
    await db.insert([
      transition === "packed normalization" ? 4099 : transition === "full carry" ? 4095 : 7,
    ]);
}
function crashCause(error: unknown): boolean {
  for (let e: unknown = error; e instanceof Error; e = e.cause)
    if (
      ["SimulatedCrash", "InvalidStateError", "OwnershipLostError", "StoreClosedError"].includes(
        e.name,
      ) ||
      e.message === "Simulated crash"
    )
      return true;
  return false;
}
function interruptionCases(seed: number): void {
  for (const build of ["current", "peer"] as const)
    it(`publication interruption and ordinary retry ${build}, seed ${String(seed)}`, async () => {
      for (const transition of transitions)
        for (const edge of edges) {
          reach.beginHistory();
          const plan = { seed, crashAtStep: Infinity };
          const disk = fastSimulatedImage(images[transition], plan),
            locks = new SimLocks();
          const db = await (build === "current" ? openDirectory : old.open)(disk, locks);
          let armed = false;
          const before = await db.pages(),
            rewritten: number[] = [];
          const suffix =
            transition === "packed normalization"
              ? [4]
              : transition === "full carry"
                ? [4096]
                : transition === "partial edit"
                  ? [1]
                  : [8];
          const nextCounts =
            transition === "packed normalization"
              ? [4096, 4]
              : transition === "full carry"
                ? [4096]
                : transition === "partial edit"
                  ? [4, 2, 1]
                  : [8];
          const kept =
            transition === "packed normalization" ? 1 : transition === "partial edit" ? 2 : 0;
          let indexSeen = false;
          if (kept > 0) expect(before[0]?.ref.extent.offset).toBe(before[1]?.ref.extent.offset);
          const begin = db.space.beginWrite.bind(db.space);
          db.space.beginWrite = (...args) => {
            const writer = begin(...args),
              write = writer.write.bind(writer);
            writer.write = async (parts) => {
              const isPage = parts.some(
                (p) => p[0] === 77 && p[1] === 71 && p[2] === 80 && p[3] === 49,
              );
              const isIndex = parts.some(
                (p) => p[0] === 77 && p[1] === 71 && p[2] === 73 && p[3] === 49,
              );
              if (armed && isPage)
                for (const p of parts)
                  if (p[0] === 77 && p[1] === 71 && p[2] === 80 && p[3] === 49)
                    rewritten.push(
                      decodeGroupPage(p, { allocate: () => true, free: () => undefined }).value
                        .length,
                    );
              if (armed && isIndex) {
                const bytes = parts.find(
                  (p) => p[0] === 77 && p[1] === 71 && p[2] === 73 && p[3] === 49,
                );
                if (bytes === undefined) throw new Error("missing index");
                const entries = decodeGroupIndex(bytes, {
                  allocate: () => true,
                  free: () => undefined,
                }).value;
                deepStrictEqual(
                  entries.map((p) => p.groupCount),
                  nextCounts,
                );
                deepStrictEqual(entries.slice(0, kept), before.slice(0, kept));
                indexSeen = true;
              }
              const result = await write(parts);
              if (
                armed &&
                ((edge === "page written" && isPage) || (edge === "index written" && isIndex))
              ) {
                deepStrictEqual(rewritten, suffix);
                armed = false;
                disk.powerLoss();
                throw new SimulatedCrash();
              }
              return result;
            };
            return writer;
          };
          const publish = db.session.publish.bind(db.session);
          db.session.publish = async (root) => {
            const at = edges.indexOf(edge) - 2;
            if (armed && at >= 0) {
              deepStrictEqual(rewritten, suffix);
              expect(indexSeen).toBe(true);
              armed = false;
              plan.crashAtStep = disk.steps + at;
            }
            return publish(root);
          };
          try {
            await change(db, transition); // Strict durable acknowledgement precedes the armed maintenance.
            armed = true;
            // Another in-flight waiter may first report the dead handle/fence after power loss.
            // Only crash/closed-ownership errors are allowed; recovered values remain exact.
            await expect(db.settle(), `${transition}/${edge}`).rejects.toSatisfy(crashCause);
            expect(disk.crashes, `${transition}/${edge} reached its physical crash`).toBe(1);
          } finally {
            locks.reset();
            try {
              await db.close();
            } catch (error) {
              expect(disk.crashes, `cleanup after ${transition}/${edge}: ${String(error)}`).toBe(1);
            }
          }
          const retry = await openDirectory(disk, locks);
          try {
            deepStrictEqual(await retry.rows(), values(transition));
            await retry.settle();
            await retry.space.audit();
            const recovered = await retry.pages();
            const counts = recovered.map((p) => p.groupCount);
            deepStrictEqual(counts, nextCounts);
            deepStrictEqual(recovered.slice(0, kept), before.slice(0, kept));
            await retry.insert([10000]);
            await retry.settle();
            const count =
              before.reduce((n, p) => n + p.groupCount, 0) +
              (transition === "partial edit" ? 0 : 1) +
              1;
            deepStrictEqual(
              (await retry.pages()).map((p) => p.groupCount),
              partition(count),
            );
          } finally {
            await retry.close();
          }
          expect(retry.governor.usedBytes).toBe(0);
          const peer = await old.open(disk, locks);
          try {
            deepStrictEqual(await peer.rows(), [...values(transition), 10000]);
            await peer.insert([10001]);
            await peer.settle();
            await peer.space.audit();
          } finally {
            await peer.close();
          }
          const reopened = await openDirectory(disk, locks);
          try {
            deepStrictEqual(await reopened.rows(), [...values(transition), 10000, 10001]);
            await reopened.space.audit();
          } finally {
            await reopened.close();
          }
          reach.reach(transition);
          reach.reach(edge);
          reach.reach("acknowledged values recovered");
          reach.reach("retry both writers");
          reach.reach(`interrupted ${build} writer`);
        }
    }, 300_000);
}
/** Observe an opener immediately, before its owner does work/cleanup. The settlement
 * never rejects early; the caller still throws the original error at its existing await. */
export function settleDirectoryOpen<T>(
  opening: Promise<T>,
): Promise<{ db: T } | { error: unknown }> {
  return opening.then(
    (db) => ({ db }),
    (error: unknown) => ({ error }),
  );
}
function competingOpenCases(transition: Transition): void {
  for (const first of ["current", "peer"] as const)
    it(`two competing opens: ${first} owns ${transition}`, async () => {
      reach.beginHistory();
      const files = loadRawDirectoryFiles(images[transition]),
        locks = new SimLocks();
      const owner = await (first === "current" ? openDirectory : old.open)(files, locks);
      let settled = false;
      const waiting = settleDirectoryOpen(
        (first === "current" ? old.open : openDirectory)(files, locks).then((db) => {
          settled = true;
          return db;
        }),
      );
      try {
        await yieldTask();
        await yieldTask();
        expect(settled, "the second opener waits on the shared fence").toBe(false);
        await change(owner, transition);
        await owner.settle();
        await owner.space.audit();
      } finally {
        await owner.close();
      }
      const opened = await waiting;
      if ("error" in opened) throw opened.error;
      const next = opened.db;
      try {
        deepStrictEqual(await next.rows(), values(transition));
        await next.insert([10000]);
        await next.settle();
        await next.space.audit();
      } finally {
        await next.close();
      }
      const reopened = await openDirectory(files, locks);
      try {
        deepStrictEqual(await reopened.rows(), [...values(transition), 10000]);
      } finally {
        await reopened.close();
      }
      reach.reach(`concurrent ${first} owner`);
      reach.reach(transition);
    }, 60_000);
}
function damageCases(transition: Transition): void {
  for (const build of ["current", "peer"] as const)
    it(`${build} refuses damaged page/index after ${transition}`, async () => {
      reach.beginHistory();
      const files = loadRawDirectoryFiles(images[transition]),
        locks = new SimLocks();
      const db = await openDirectory(files, locks);
      await change(db, transition);
      await db.settle();
      const pages = await db.pages();
      const index = db.path.state().root.tables.find((t) => t.tableId === 1)?.groups;
      expect(index).toBeDefined();
      const target = pages.at(-1)?.ref;
      expect(target).toBeDefined();
      await db.close();
      const image = snapshotDirectoryFiles(files);
      for (const [kind, ref] of [
        ["page", target],
        ["index", index],
      ] as const) {
        if (ref === undefined) throw new Error("missing damage target");
        const broken = loadRawDirectoryFiles(image),
          data = broken.files.get("data");
        if (data === undefined) throw new Error("missing data");
        const at = ref.extent.offset + ref.offset + ref.length - 1;
        data.bytes[at] = (data.bytes[at] ?? 0) ^ 1;
        await expect(
          (build === "current" ? openDirectory : old.open)(broken, new SimLocks()),
        ).rejects.toThrow(/checksum|corrupt/i);
        reach.reach(`damaged ${kind} refused`);
      }
      reach.reach(`damage refused by ${build}`);
      reach.reach(transition);
    }, 60_000);
}
