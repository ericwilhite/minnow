/**
 * A reader hold whose figure is read live (a governor grant's held bytes) moves a waiting
 * statement's bound at once, in either direction (#71 r10 review P2; the r9 partial-release
 * probe). Its figure changes with nothing the resident epoch or the registry's version sees, so
 * it is never memoized; a hold the engine registers says its figure is resident (it moves only
 * with the resident epoch) and keeps the memo.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5; memory/README.md "the memo rule": a memo only saves reading an
 * unchanged figure): the bound is what can come back now; a request above it is refused at once.
 * The cases run with and without a state version (the engine's `ViewPinSpace` memoizes a single
 * set's union only with one).
 */
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { ReaderRegistry, ViewPinSpace } from "../write/state.js";

const M = 1 << 20;
const turns = async () => {
  for (let i = 0; i < 6; i++) await new Promise<void>((resolve) => setImmediate(resolve));
};

for (const versioned of [false, true]) {
  it(`counts a live hold's growth at once (state version ${String(versioned)})`, async () => {
    const g = new Governor(20 * M),
      readers = new ReaderRegistry(),
      view = readers.open();
    const space = new ViewPinSpace(readers, versioned ? () => 0 : undefined, () => 0);
    const set = space.of([view], []),
      own = { grants: [], pins: () => set };
    const grant = await g.admit({
      label: "reader-backed buffer",
      minimumBytes: 2 * M,
      spillable: true,
    });
    readers.holdUntilOlderClose(
      () => grant.close(),
      () => grant.held,
    );
    const stop = new AbortController();
    let status = "pending";
    let ask: Promise<void> | undefined;
    try {
      expect(g.servableNow(own)).toBe(g.capBytes - g.reserveBytes - grant.held);
      expect(grant.tryGrow(4 * M)).toBe(true);
      expect(grant.allocate(grant.held)).toBe(true);
      const expected = g.capBytes - g.reserveBytes - grant.held;
      expect(g.servableNow(own)).toBe(expected);
      ask = g
        .admit({
          label: "read",
          minimumBytes: expected + 1,
          holdings: () => own,
          signal: stop.signal,
          spillable: false,
        })
        .then(
          (granted) => {
            granted.close();
            status = "served";
          },
          (error: unknown) => {
            status = String((error as { sqlState?: string }).sqlState ?? error);
          },
        );
      await turns();
      expect(status).toBe("53200");
    } finally {
      stop.abort();
      await ask;
      readers.close(view);
      expect(g.usedBytes).toBe(0);
    }
  });

  it(`counts a live hold's partial release at once (state version ${String(versioned)})`, async () => {
    const g = new Governor(20 * M),
      readers = new ReaderRegistry(),
      view = readers.open();
    const space = new ViewPinSpace(readers, versioned ? () => 0 : undefined, () => 0);
    const set = space.of([view], []),
      own = { grants: [], pins: () => set };
    const grant = await g.admit({ label: "retired extent", minimumBytes: 6 * M, spillable: false });
    const budget = g.capBytes - g.reserveBytes;
    try {
      readers.holdUntilOlderClose(
        () => grant.close(),
        () => grant.held,
      );
      expect(g.servableNow(own)).toBe(budget - grant.held);
      grant.release(4 * M);
      expect(g.servableNow(own)).toBe(budget - grant.held);
    } finally {
      readers.close(view);
      expect(g.usedBytes).toBe(0);
    }
  });
}
