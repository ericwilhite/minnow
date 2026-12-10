/**
 * The memory sizes the documentation states are the sizing module's (write/step-charge.ts, and the
 * ordered entries' leaves it charges by), so a change to one fails here until the other follows
 * (#70 round 13 review, P3: the guide said 16–43 B a mark, though a table's first mark costs 512 B,
 * and the changelog kept an obsolete 536 B first leaf).
 */
import { readFileSync } from "node:fs";
import { expect, it } from "vitest";
import { ORDERED_LEAF_BYTES, ORDERED_SLAB_BYTES, ORDERED_SOLO_BYTES } from "./ordered-entries.js";
import {
  MARK_ARRAY_BYTES,
  MARK_FIRST_BYTES,
  MARK_MIN_SLOTS,
  MARK_SLOT_BYTES,
  MARK_TABLE_BYTES,
  markArrayBytes,
  markSlotsFor,
} from "./step-charge.js";

const docs = (page: string) =>
  readFileSync(
    new URL(`../../../../../apps/site/content/docs/${page}`, import.meta.url),
    "utf8",
  ).replace(/\s+/g, " ");
const nextChangelog = () =>
  readFileSync(new URL("../CHANGELOG.md", import.meta.url), "utf8").replace(/\s+/g, " ");
const n = (bytes: number) => bytes.toLocaleString("en-US");

/** A mark's share of its table's slots: at the load limit, and just after the table doubled. */
function perMark(): { least: number; most: number } {
  // The table that just grew past `size` marks, and the most it holds before growing again.
  const size = 3 * 1024 + 1;
  const slots = markSlotsFor(size);
  const slotBytes = markArrayBytes(slots) - MARK_ARRAY_BYTES;
  return { least: Math.round(slotBytes / ((slots * 3) / 4)), most: Math.round(slotBytes / size) };
}

it("states the deletion mark sizes the sizing module charges", () => {
  const { least, most } = perMark();
  expect([least, most]).toEqual([21, 43]);
  expect(MARK_MIN_SLOTS).toBe(8);
  const memory = docs("engine/memory.mdx");
  expect(memory).toContain(
    `a table of ${String(MARK_SLOT_BYTES)}-byte slots that is at most three quarters full and doubles as it grows`,
  );
  expect(memory).toContain(
    `A table's first mark costs ${n(MARK_FIRST_BYTES)} bytes: the table's ${String(MARK_TABLE_BYTES)}, its slot array's ${String(MARK_ARRAY_BYTES)} and eight slots.`,
  );
  expect(memory).toContain(`a mark costs from about ${String(least)} to ${String(most)} bytes`);
  expect(memory).toContain("A table whose marks were partly pruned keeps its capacity");
  const changelog = nextChangelog();
  expect(changelog).toContain(
    `${n(MARK_FIRST_BYTES)} bytes for a table's first mark and about ${String(least)} to ${String(most)} bytes for each further one`,
  );
});

it("states the index leaf sizes the sizing module charges", () => {
  const changelog = nextChangelog();
  expect(changelog).toContain(
    `An index's first leaf is alone (${n(ORDERED_SOLO_BYTES)} bytes), and each next shared array holds twice as many leaves, up to 16 (${n(ORDERED_SLAB_BYTES)} bytes, ${n(ORDERED_LEAF_BYTES)} a leaf), so a small table's index asks for ${n(ORDERED_SOLO_BYTES)} bytes, not ${n(ORDERED_SLAB_BYTES)}.`,
  );
  expect(changelog).not.toContain("536 bytes");
});
