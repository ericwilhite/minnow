/**
 * The state pin replay keeps prepaid from one step to the next is retired when the open ends, and
 * only then: an open that replayed no step keeps the metadata headroom it prepared (#70 round 9
 * review: the mutant that retired it at every open's end was seen only as a governor stall after
 * 5 s, a later query's fixed buffers waiting for the headroom it took). Law: write/engine.ts
 * `#replayStep` and the open's retirement, and memory/governor.ts rule 2 (credit held is credit
 * a holder will use).
 */
import { afterEach, expect, it, vi } from "vitest";
import { WriteCredits } from "../write/credits.js";
import {
  autocommit,
  batch,
  Harness,
  ints,
  tableInput,
  column,
  INT,
} from "../write/test-support.js";

afterEach(() => {
  vi.restoreAllMocks();
});

/** The write owner's credits, and the headroom its open's minimum prepared first. */
function watchCredits() {
  const seen: { credits: WriteCredits | null; prepared: number | null } = {
    credits: null,
    prepared: null,
  };
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const prepare = WriteCredits.prototype.prepareMetadata;
  vi.spyOn(WriteCredits.prototype, "prepareMetadata").mockImplementation(function (
    this: WriteCredits,
    ...args: Parameters<WriteCredits["prepareMetadata"]>
  ) {
    seen.credits ??= this;
    seen.prepared ??= args[0];
    return prepare.apply(this, args);
  });
  return seen;
}

it("keeps the prepared headroom after an open that replayed nothing", async () => {
  const h = new Harness("strict", "sim");
  const path = await h.open();
  await autocommit(path, async (s) => {
    await s.changeCatalog({
      kind: "createTable",
      table: tableInput("t", [column("id", INT, false)]),
    });
  });
  await path.quiesce();
  await path.recycleLog();
  await h.close();
  const seen = watchCredits();
  await h.open();
  try {
    const credits = seen.credits;
    if (credits === null || seen.prepared === null) throw new Error("no metadata was prepared");
    expect(seen.prepared, "the open prepared headroom").toBeGreaterThan(0);
    expect(credits.metadataHeadroom, "the open's prepared headroom, kept").toBe(seen.prepared);
  } finally {
    await h.close();
  }
});

it("retires the replay pin when an open that replayed steps ends", async () => {
  const h = new Harness("strict", "sim");
  const path = await h.open();
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false)]),
        })
      ).id ?? 0;
  });
  for (let k = 0; k < 4; k++)
    await autocommit(path, (s) => s.table(t).insert(batch(ints([k])), null));
  await h.abandon();
  const seen = watchCredits();
  await h.open();
  try {
    const credits = seen.credits;
    if (credits === null) throw new Error("no metadata was prepared");
    expect(credits.metadataHeadroom, "no step's pin outlives the open").toBe(0);
  } finally {
    await h.close();
  }
});
