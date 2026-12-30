/**
 * A hello sweeps the owner's per-client state (remembered generations, the request ledger) at
 * most once per `HELLO_SWEEP_INTERVAL_MS`: a mass reconnect is not clients × entries of work.
 * The generation decision itself never waits for a sweep (server.ts `claimGeneration`).
 */
import { expect, it } from "vitest";
import { CLIENT_RETRY_WINDOW_MS } from "../format/ledger.js";
import type { OwnerEngine } from "./engine.js";
import { HELLO_SWEEP_INTERVAL_MS, OwnerServer } from "./server.js";

function serverAt(clock: { now: number }) {
  const prunes: number[] = [];
  const engine = { ledger: { prune: (now: number) => prunes.push(now) } } as unknown as OwnerEngine;
  const server = new OwnerServer(engine, {
    ownerId: "o",
    epoch: 1,
    build: "t",
    now: () => clock.now,
  });
  return { server, prunes };
}

const id = (n: number) => n.toString(16).padStart(32, "0");

it("prunes the ledger at most once per interval however many clients say hello", () => {
  const clock = { now: 1_000_000 };
  const { server, prunes } = serverAt(clock);
  for (let i = 0; i < 1_000; i++) expect(server.claimGeneration(id(i), 1)).toBe(true);
  expect(prunes).toEqual([1_000_000]);
  clock.now += HELLO_SWEEP_INTERVAL_MS - 1;
  server.claimGeneration(id(5_000), 1);
  expect(prunes).toHaveLength(1);
  clock.now += 1;
  server.claimGeneration(id(5_001), 1);
  expect(prunes).toEqual([1_000_000, 1_000_000 + HELLO_SWEEP_INTERVAL_MS]);
  // A clock that steps back sweeps again rather than waiting out the gap.
  clock.now -= 10_000;
  server.claimGeneration(id(5_002), 1);
  expect(prunes).toHaveLength(3);
});

it("decides stale generations exactly at the window, whether or not a sweep ran", () => {
  const clock = { now: 5_000_000 };
  const { server } = serverAt(clock);
  expect(server.claimGeneration(id(1), 3)).toBe(true);
  expect(server.claimGeneration(id(1), 3)).toBe(false);
  expect(server.claimGeneration(id(1), 2)).toBe(false);
  expect(server.claimGeneration(id(1), 4)).toBe(true);
  // At the window's edge the entry still counts; past it, it is forgotten, even when no sweep
  // ran in between (another client's hello a moment earlier kept the sweep from running).
  clock.now += CLIENT_RETRY_WINDOW_MS;
  expect(server.claimGeneration(id(1), 4)).toBe(false);
  server.claimGeneration(id(2), 1);
  clock.now += 1;
  expect(server.claimGeneration(id(1), 1)).toBe(true);
});
