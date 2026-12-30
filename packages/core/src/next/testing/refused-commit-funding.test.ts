import { afterEach, expect, it, vi } from "vitest";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { SEQUENCE_LOG_BYTES } from "../write/commit-buffers.js";
import { WriteCredits } from "../write/credits.js";
import { StorageCore } from "./storage-core.js";
import { publicOwner } from "./public-owner.test.fixture.js";

afterEach(() => vi.restoreAllMocks());

/**
 * A commit that waited for its window pins the funding until it starts encoding. When metadata grew
 * meanwhile, its growth asks again; refused then, the commit must give the funding up. Otherwise no
 * reclaim returns the 6 MiB window from the idle writer, and the safety order, which counts an idle
 * writer's credit as finite, lets a later statement wait for it without end (found beside parked
 * cursors at a 24 MiB cap). Only the room the writer always keeps to log sequences stays.
 */
it("gives back the window of a commit refused after it was funded", async () => {
  const owner = await publicOwner({ core: new StorageCore() });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");

  const seen: { credits: WriteCredits | null } = { credits: null };
  const prepareCommit = Reflect.get(WriteCredits.prototype, "prepareCommit");
  let armed = false;
  vi.spyOn(WriteCredits.prototype, "prepareCommit").mockImplementation(function (
    this: WriteCredits,
    ...args
  ) {
    seen.credits = this;
    if (armed) {
      // Another statement's admission took the idle writer's forecasts; its metadata step is next.
      this.reclaimIdleForecasts();
      void this.prepareMetadata(METADATA);
    }
    return prepareCommit.apply(this, args);
  });
  await db.execute("INSERT INTO t VALUES (1, 'a')");
  const credits = seen.credits;
  if (credits === null) throw new Error("No commit was prepared");
  const idleWindow = () => {
    credits.reclaimIdleForecasts();
    return credits.commits.held - credits.commits.allocated;
  };
  expect(idleWindow()).toBe(SEQUENCE_LOG_BYTES);

  const METADATA = 64 * 1024;
  let rounds = 0;
  const admitGroup = Reflect.get(Governor.prototype, "admitGroup");
  vi.spyOn(Governor.prototype, "admitGroup").mockImplementation(async function (
    this: Governor,
    options,
  ) {
    if (options.label !== "complete grow write commit buffers")
      return admitGroup.call(this, options);
    if (++rounds > 1) throw new MemoryAdmissionError(options.label, METADATA, 0);
    const grants = await admitGroup.call(this, options);
    // Metadata grows while the commit's wait is served: its growth must ask once more.
    if (!credits.metadata.allocate(METADATA)) throw new Error("The metadata step was not funded");
    return grants;
  });
  armed = true;
  await expect(db.execute("INSERT INTO t VALUES (2, 'b')")).rejects.toMatchObject({
    name: "MemoryAdmissionError",
  });
  armed = false;
  expect(rounds).toBeGreaterThan(1);
  vi.restoreAllMocks();
  credits.metadata.free(METADATA);
  expect(idleWindow()).toBe(SEQUENCE_LOG_BYTES);

  await db.execute("INSERT INTO t VALUES (3, 'c')");
  expect((await db.query("SELECT id FROM t ORDER BY id")).rows()).toEqual([{ id: 1 }, { id: 3 }]);
  await owner.close();
});
