/**
 * A run reader a statement's read opens while a parked cursor keeps the rest of the memory.
 *
 * Law (next/memory/README.md, read steps and "The backstop"): opening it is part of the read's
 * step, so it may use the progress reserve, and when that is taken too it is refused with 53200
 * (`overCap: false`) rather than left waiting for the cursor's reader. Seen as two lookups that
 * waited for good for 104 bytes.
 */
import { afterEach, expect, it, vi } from "vitest";
import type { RunRef } from "../format/manifest.js";
import { Governor } from "../memory/governor.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { need } from "./bytes.js";
import { RunReader } from "./runs.js";
import { autocommit, batch, column, Harness, INT, ints, tableInput } from "./test-support.js";

const CAP = 24 << 20;
const DEADLINE_MS = 5_000;

afterEach(() => vi.restoreAllMocks());

it.each([
  ["opens from the progress reserve", false],
  ["is refused when the reserve is taken too", true],
])("%s", async (_, reserveTaken) => {
  const harness = new Harness("strict", "memory");
  const refs: RunRef[] = [];
  const openReader = RunReader.open.bind(RunReader);
  vi.spyOn(RunReader, "open").mockImplementation((...args) => {
    refs.push(args[1]);
    return openReader(...args);
  });
  const first = await harness.open();
  let table = 0;
  await autocommit(first, async (statement) => {
    const made = await statement.changeCatalog({
      kind: "createTable",
      table: tableInput("t", [column("id", INT, false)]),
    });
    table = made.id ?? 0;
  });
  const ids = Array.from({ length: 5_000 }, (__, at) => at * 2);
  await autocommit(first, (statement) => statement.table(table).insert(batch(ints(ids)), null));
  await first.recycleLog();
  await first.quiesce();
  // Its key lies between the stored ones: the check for a duplicate reads the run.
  await autocommit(first, (statement) => statement.table(table).insert(batch(ints([101])), null));
  expect(refs.length).toBeGreaterThan(0);
  const ref = need(refs[0]);

  const governor = new Governor(CAP);
  Object.defineProperty(harness, "governor", { value: governor });
  const path = await harness.reopen();
  await path.quiesce();
  const [cursor] = await governor.admitGroup({
    label: "a cursor",
    grants: [
      {
        label: "a cursor",
        minimumBytes:
          governor.capBytes - governor.usedBytes - (reserveTaken ? 0 : governor.reserveBytes),
        spillable: false,
      },
    ],
    ...(reserveTaken ? { includesProgress: true } : {}),
  });
  const unpark = governor.waitForCaller(() => ({ grants: cursor === undefined ? [] : [cursor] }));
  // The writer's own idle credit is in use too: the reader has nothing of its own to grow into.
  const used = path.writerHoldings().grants.map((grant) => {
    const bytes = grant.held - grant.allocated;
    expect(grant.allocate(bytes)).toBe(true);
    return () => {
      grant.free(bytes);
    };
  });
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const opened = Promise.resolve(path.shared.runReader(ref)).then(
      () => "opened",
      (error: unknown) => error,
    );
    const outcome = await Promise.race([
      opened,
      new Promise((resolve) => {
        timer = setTimeout(() => {
          resolve("still waits");
        }, DEADLINE_MS);
      }),
    ]);
    if (reserveTaken) expect(outcome).toMatchObject({ sqlState: "53200", overCap: false });
    else expect(outcome).toBe("opened");
  } finally {
    clearTimeout(timer);
    unpark();
    for (const free of used) free();
    cursor?.close();
  }
  expect(path.failure).toBeNull();
  await harness.close();
  expect(governor.usedBytes).toBe(0);
});

it("a merge that joins a read's open of a run goes on when that read is refused", async () => {
  const harness = new Harness("strict", "memory");
  const first = await harness.open();
  let table = 0;
  await autocommit(first, async (statement) => {
    const made = await statement.changeCatalog({
      kind: "createTable",
      table: tableInput("t", [column("id", INT, false)]),
    });
    table = made.id ?? 0;
  });
  // Two runs of one index, which compact() merges.
  for (const from of [0, 1]) {
    const ids = Array.from({ length: 2_000 }, (_, at) => at * 2 + from);
    await autocommit(first, (statement) => statement.table(table).insert(batch(ints(ids)), null));
    await first.recycleLog();
    await first.quiesce();
  }
  const path = await harness.reopen();
  await path.quiesce();
  const runs = [...need(path.state().tables.get(table)).runs.values()].flat();
  expect(runs).toHaveLength(2);
  const ref = need(runs[0]);

  // The read's open waits until the merge has joined it, and is refused then.
  const open = RunReader.open.bind(RunReader);
  const opens: RunRef[] = [];
  let refuse: (error: Error) => void = () => undefined;
  vi.spyOn(RunReader, "open").mockImplementation((...args) => {
    opens.push(args[1]);
    if (opens.length > 1) return open(...args);
    return new Promise((_, reject) => {
      refuse = reject;
    });
  });
  const read = Promise.resolve(path.shared.runReader(ref)).then(
    () => "opened",
    (error: unknown) => error,
  );
  const merged = path.compact();
  await new Promise((resolve) => setTimeout(resolve, 50));
  expect(opens).toEqual([ref]);
  refuse(new MemoryAdmissionError("a run reader", 104, 1, "needs memory held beside it"));

  expect(await read).toMatchObject({ sqlState: "53200" });
  expect((await merged).indexRunsMerged).toBeGreaterThanOrEqual(runs.length);
  expect(opens.filter((opened) => opened === ref)).toHaveLength(2);
  expect(path.failure).toBeNull();
  await harness.close();
});
