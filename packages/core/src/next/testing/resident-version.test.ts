/**
 * The #77 r2 review's F1, for both kinds of hold figure: "resident" (every engine hold: it moves
 * only with the resident epoch, which `version()` now includes) and "live" (a governor grant's
 * held bytes: `version()` is NaN while one is registered, so nothing is reused).
 *
 * F1: `ViewPinSpace.version()` (#77 r3) leaves out the resident epoch that #71 r9 added to the
 * space's own union memo (`#version()`, write/state.ts). A reader hold's figure is live (a
 * memtable's charge, open run readers, a state's metadata: resident-epoch.ts), so a union can
 * change while `version()` stays. The knot ledger (`KnotLedger.totals`) reuses a space's union
 * while `version()` is unchanged: it then counts the old union, `#allFit` says everyone fits, and
 * a real knot is never refused (production: a stall; no watchdog).
 *
 * Law: governor.ts `PinSpace.version` — "A number that changes whenever any union of this space
 * may answer differently". README "Knots": a knot is refused, never left waiting.
 */
import { expect, it } from "vitest";
import { Governor, type Grant } from "../memory/governor.js";
import { ReaderRegistry, ViewPinSpace } from "../write/state.js";
import { residentChanged } from "../write/resident-epoch.js";

const M = 1 << 20;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

for (const figure of ["resident", "live"] as const) {
  it(`the contract: a union that changes changes version() (${figure})`, () => {
    const readers = new ReaderRegistry();
    const space = new ViewPinSpace(
      readers,
      () => 0,
      () => 0,
    );
    let bytes = 1 * M;
    const r = readers.open();
    readers.holdUntilOlderClose(
      () => undefined,
      () => bytes,
      figure,
    );
    const set = space.of([r], []);
    const v0 = space.version();
    const u0 = space.union([set]);
    bytes = 8 * M;
    // A resident figure moves with the epoch; a live one with nothing the space versions.
    if (figure === "resident") residentChanged();
    const u1 = space.union([set]);
    const v1 = space.version();
    expect(u1).not.toBe(u0);
    // PinSpace.version: "changes whenever any union of this space may answer differently".
    // As the ledger compares (`===`): NaN, the live answer, is never equal.
    expect(v1 === v0, "version() after the union changed").toBe(false);
  });

  it(`a knot formed by a hold's figure growing is refused, the ledger keeping no old union (${figure})`, async () => {
    const g = new Governor(20 * M);
    const readers = new ReaderRegistry();
    const space = new ViewPinSpace(
      readers,
      () => 0,
      () => 0,
    );
    // The hold's memory, held by the writer's account (not kept by any member: finite to the order,
    // counted through the union).
    const hold = await g.admit({ label: "hold memory", minimumBytes: 1 * M, spillable: false });
    let holdBytes = 1 * M;
    const rA = readers.open();
    const rB = readers.open();
    readers.holdUntilOlderClose(
      () => undefined,
      () => holdBytes,
      figure,
    );
    const setA = space.of([rA], []);
    const setB = space.of([rB], []);
    const gA = await g.admit({ label: "A keeps", minimumBytes: 2 * M, spillable: false });
    const gB = await g.admit({ label: "B keeps", minimumBytes: 2 * M, spillable: false });
    const finite = await g.admit({
      label: "finite",
      minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
      spillable: false,
    });
    const stop = new AbortController();
    const step = (label: string, keep: Grant, set: typeof setA) =>
      g
        .admitGroup({
          label,
          signal: stop.signal,
          grants: [{ label, minimumBytes: 7 * M, spillable: false }],
          holdings: () => ({ grants: [keep], pins: () => set }),
        })
        .then(
          (grants: readonly Grant[]) => {
            for (const grant of grants) grant.close();
            return "served";
          },
          (error: unknown) => {
            // A refused statement ends: it lets go of what it kept.
            keep.close();
            return (error as { sqlState?: string }).sqlState ?? (error as Error).name;
          },
        );
    const a = step("A", gA, setA);
    const b = step("B", gB, setB);
    const answers: Array<[string, string]> = [];
    void a.then((x) => answers.push(["A", x]));
    void b.then((x) => answers.push(["B", x]));
    await turn();
    // 1 + 2 + 2 + 7 = 12 <= 17.5: everyone fits at once; the ledger reads the union (1 MiB).
    g.give(0);
    g.give(0);
    await turn();
    expect(answers).toEqual([]);
    // The hold's figure grows by 7 MiB (a cold run reader decoded, a memtable charge grew): the
    // writer's account takes it from finite credit; the resident epoch moves, version() does not.
    const v0 = space.version();
    expect(g.transferCredit(finite, hold, 7 * M)).toBe(true);
    holdBytes = 8 * M;
    // A resident figure moves with the epoch; a live one with nothing the space versions.
    if (figure === "resident") residentChanged();
    expect(space.version() === v0, "version() after the figure grew").toBe(false);
    // Now 8 + 2 + 2 + 7 = 19 > 17.5 for either while the other keeps its part: a knot.
    let thrown: unknown = null;
    try {
      finite.close();
    } catch (error) {
      thrown = error;
    }
    for (let i = 0; i < 20; i++) await turn();
    const report = {
      answers: [...answers],
      thrown: thrown === null ? null : (thrown as Error).name,
      used: g.usedBytes / M,
    };
    stop.abort(new Error("cleanup"));
    await Promise.all([a, b]);
    hold.close();
    // Closing twice is a no-op: a refused statement closed what it kept.
    for (const x of [gA, gB]) x.close();
    expect(g.usedBytes).toBe(0);
    expect(report.thrown).toBeNull();
    // The youngest member of the knot (B) is refused; A is then served (8 + 2 + 7 = 17).
    expect(report.answers).toEqual([
      ["B", "53200"],
      ["A", "served"],
    ]);
  });
}
