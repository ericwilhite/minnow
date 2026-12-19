/**
 * `FtsMutations.keptBytes` is exactly what a reclaim cannot free now.
 *
 * Law (`LentHoldings.retained`, memory/governor.ts): the writer's figure counts what stays while a
 * statement holding the turn waits, never more (an over-refusal) and never less (a request waits
 * for bytes nothing frees: the bulk UPDATE hang, testing/bulk-update-writer-row-read.test.ts). The
 * FTS mutation records of a commit no publication has covered stay; covered ones return to the
 * metadata reclaim (`FtsMutations.reclaim`).
 */
import { expect, it } from "vitest";
import {
  FTS_MUTATION_BASE_BYTES,
  FTS_MUTATION_COMMIT_BYTES,
  FTS_MUTATION_ENTRY_BYTES,
  FtsMutations,
} from "../write/fts-mutations.js";

const ENTRY = FTS_MUTATION_ENTRY_BYTES;
const COMMIT = FTS_MUTATION_COMMIT_BYTES;

function counted() {
  let live = 0;
  return {
    budget: {
      allocate(bytes: number) {
        live += bytes;
        return true;
      },
      free(bytes: number) {
        live -= bytes;
      },
    },
    get live() {
      return live;
    },
  };
}

async function commit(mutations: FtsMutations, tables: readonly number[], lsn: number) {
  const prepared = await mutations.prepare(function* () {
    for (const tableId of tables) yield { kind: "ftsMutation" as const, tableId, schemaVersion: 1 };
  });
  mutations.commit(prepared, lsn);
  await mutations.release(prepared);
}

it("counts uncovered records as kept and covered ones as reclaimable", async () => {
  const memory = counted();
  const mutations = FtsMutations.create(memory.budget);
  expect(mutations.keptBytes).toBe(0);

  await commit(mutations, [1, 2], 10);
  // Two entries and their commit cell: nothing covers LSN 10 yet.
  expect(mutations.keptBytes).toBe(2 * ENTRY + COMMIT);
  expect(mutations.keptBytes).toBe(memory.live - FTS_MUTATION_BASE_BYTES);

  await commit(mutations, [3], 20);
  expect(mutations.keptBytes).toBe(3 * ENTRY + 2 * COMMIT);

  // A publication covers LSN 10: its records may go, LSN 20's stay.
  mutations.covered(10);
  expect(mutations.keptBytes).toBe(ENTRY + COMMIT);
  // Still allocated until a reclaim runs, which frees exactly the rest.
  expect(memory.live - FTS_MUTATION_BASE_BYTES).toBe(3 * ENTRY + 2 * COMMIT);
  await mutations.reclaim();
  expect(memory.live - FTS_MUTATION_BASE_BYTES).toBe(ENTRY + COMMIT);
  expect(mutations.keptBytes).toBe(ENTRY + COMMIT);

  mutations.covered(20);
  expect(mutations.keptBytes).toBe(0);
  await mutations.reclaim();
  expect(memory.live).toBe(FTS_MUTATION_BASE_BYTES);

  await mutations.close();
  expect(memory.live).toBe(0);
  expect(mutations.keptBytes).toBe(0);
});
