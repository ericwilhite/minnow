/**
 * A replayed step's text columns in the live chunk (REPLAY_LIVE_COLUMNS_SUMMED, #123 r2 Opus gate
 * P2-1): a table of four text columns and no index, one short row, then 2,047 rows of 4,000-byte
 * values with every fifth value NULL in each column (not a dense append), so the second commit's
 * step goes into the live chunk value by value. `Memtable.append` fills the step's columns one after
 * another; its exact charge summed each column's arena at its own peak, replaced half included:
 * 50,344,292 B for 37,748,736 B used, past even the replay campaign's 1.25 law by 1,519,972 B.
 *
 * Law: the memory page (docs/engine/memory.mdx "Opening after a crash"): a step is sized exactly,
 * each buffer as it grows in the order its values arrive, but for the key batch, the leaves and the
 * lists of NULLs; with no index there is no key batch or leaf, and the lists of NULLs (256 B a
 * column) are in the fixed arrays' 64 KiB. So its exact charge is at most what it uses plus 64 KiB;
 * and memtable rule 2: what it uses is within its charge. Measured through `#replayRows` on a
 * power-loss reopen, by the replay allocation oracle.
 */
import { expect, it } from "vitest";
import { RECOVERY_SCAN_BYTES } from "../format/log-frame.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  powerLossImage,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";
import { watchReplayAllocations } from "./replay-allocations.js";

it("charges a replayed step's live text columns one after another", async () => {
  const columns = 4,
    rows = 2047,
    width = 4000;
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
          table: tableInput(
            "items",
            Array.from({ length: columns }, (_, c) => column(`c${String(c)}`, TEXT)),
            { primaryKey: null },
          ),
        })
      ).id ?? 0;
  });
  const step = (count: number, length: number) =>
    batch(
      ...Array.from({ length: columns }, (_, c) =>
        texts(
          Array.from({ length: count }, (_, r) =>
            length > 1 && (r + c) % 5 === 0 ? null : String(r).padEnd(length, "x"),
          ),
        ),
      ),
    );
  await autocommit(path, (s) => s.table(table).insert(step(1, 1), null));
  await autocommit(path, (s) => s.table(table).insert(step(rows, width), null));
  const fork = new Harness("strict", "sim", undefined, powerLossImage(h.disk), {
    merges: { mode: "off" },
  });
  await h.close();
  const watch = watchReplayAllocations(RECOVERY_SCAN_BYTES);
  try {
    await fork.open();
    watch.opened();
    const steps = watch.steps.filter((s) => !s.read && s.exact > 1 << 20);
    // The commit's decoded columns' hold, then its rows' step into the live chunk (four text
    // arenas of 8 MiB = 32 MiB; bulk flat validity append avoids the extra replaced-half peak).
    expect(steps.at(-1)?.used).toBeGreaterThanOrEqual(32 * 2 ** 20);
    for (const s of steps) {
      expect(s.used, "within its exact charge").toBeLessThanOrEqual(s.exact);
      expect(s.exact, "the step law on crash replay").toBeLessThanOrEqual(s.used + 64 * 1024);
    }
    expect(watch.unadmitted()).toEqual([]);
  } finally {
    watch.stop();
    await fork.close();
  }
}, 120_000);
