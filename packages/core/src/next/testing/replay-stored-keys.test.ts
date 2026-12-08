/**
 * A replayed key its live key delta already holds (REPLAY_EXISTING_KEY_RECHARGE, #123 review
 * P2-2): two indexes over one text column, 256 rows of 8,188-byte values filling each key arena to
 * 256 bytes short of 2 MiB, then the first value committed again. Its step adds an entry to each
 * delta's existing key (`KeyDelta.add`), and grows no key arena; its text chunk's arena doubles
 * (4 MiB used). Its exact charge priced a new key in each, both key arenas doubled: 8,439,876 B
 * for 4,194,304 used, 1,393,900 B past the step law.
 *
 * Law: the memory page (docs/engine/memory.mdx "Opening after a crash"): a step is charged what
 * it stores, sized exactly, but for the key batch (up to 1.5 MiB), each index's leaves (its
 * slab of 2,049 leaves, a 512-byte summary, and 16 bytes for each 32 entries) and the fixed
 * arrays' 64 KiB, so its exact charge is at most what it uses plus those; and memtable rule 2: what
 * it uses is within its charge. The lookup that finds the key borrows only credit the row
 * account holds (`#replayScratch`), so the allocation oracle finds nothing unadmitted.
 */
import { expect, it } from "vitest";
import { RECOVERY_SCAN_BYTES } from "../format/log-frame.js";
import { need } from "../write/bytes.js";
import { orderedSlabBytes } from "../write/ordered-entries.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  powerLossImage,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";
import { watchReplayAllocations } from "./replay-allocations.js";

it("charges a replayed key its live delta holds no key growth", async () => {
  const h = new Harness("strict", "sim", undefined, undefined, {
    merges: { mode: "off" },
    logRecycleBytes: 1 << 30,
  });
  const path = await h.open();
  let table = 0;
  await autocommit(path, async (s) => {
    table =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("items", [column("v", TEXT), column("i", INT)], { primaryKey: null }),
        })
      ).id ?? 0;
  });
  const v = need(need(path.catalog.table(table)).columns[0]).id;
  for (const name of ["a", "b"])
    await autocommit(path, async (s) => {
      await s.changeCatalog({
        kind: "createIndex",
        index: { name, tableId: table, columnIds: [v], unique: false, role: "secondary" },
      });
    });
  const value = (k: number) => ("v" + String(k)).padEnd(8188, "x");
  const insert = (ids: number[]) =>
    autocommit(path, (s) => s.table(table).insert(batch(texts(ids.map(value)), ints(ids)), null));
  await insert(Array.from({ length: 256 }, (_, k) => k));
  await insert([0]);
  const fork = new Harness("strict", "sim", undefined, powerLossImage(h.disk), {
    merges: { mode: "off" },
  });
  await h.close();
  const watch = watchReplayAllocations(RECOVERY_SCAN_BYTES);
  try {
    await fork.open();
    watch.opened();
    const slack = 1.5 * 2 ** 20 + 65536 + 2 * (orderedSlabBytes(2049) + 512 + 16 * (2049 + 9));
    const steps = watch.steps.filter((step) => !step.read);
    // The 256 rows' step, then the repeated row's.
    expect(steps.length).toBeGreaterThanOrEqual(2);
    for (const step of steps) {
      expect(step.used, "within its exact charge").toBeLessThanOrEqual(step.exact);
      expect(step.exact, "the step law on crash replay").toBeLessThanOrEqual(step.used + slack);
    }
    // Its text chunk's arena doubles (4 MiB used); neither key arena does.
    const last = need(steps.at(-1));
    expect(last.exact - last.used, "no key arena doubled").toBeLessThan(2 ** 20);
    expect(watch.unadmitted()).toEqual([]);
  } finally {
    watch.stop();
    await fork.close();
  }
}, 120_000);
