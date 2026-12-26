/**
 * `checkIntegrity()` while tables are dropped, made and changed.
 *
 * Law: the storage guide's "Checking integrity": the check "checks the data as it was when the check
 * began", and "names only damage the check has found in stored data". So whatever DDL commits while
 * it runs, it finds a sound database sound.
 *
 * Generated: four tables with an index each, in one or many row groups; at any one of the check's
 * reads of the store, one to three statements that drop, make or change tables and indexes commit;
 * with the indexes checked and without.
 *
 * Limits: one owner over simulated files; a check short of memory is integrity-memory-refusal's.
 */
import { afterAll, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, INTEGRITY_BESIDE_DDL_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });
/** How long a read of the store waits for the statements that run beside it. */
const BLOCKED_MS = 200;
const reach = createReach("next-integrity-beside-ddl", INTEGRITY_BESIDE_DDL_REACH);
afterAll(() => {
  reach.assertReached();
});

for (const seed of seedsFor("next-integrity-beside-ddl", [1, 2, 3, 4, 5, 6, 7, 8]))
  it(`seed ${String(seed)}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n);
    const core = new StorageCore(256);
    /** Called before each read of the store. */
    let beforeRead: () => Promise<void> = () => Promise.resolve();
    const { backend } = core.harness;
    const openStore = backend.open.bind(backend);
    vi.spyOn(backend, "open").mockImplementation(async (lease) => {
      const session = await openStore(lease);
      const readData = session.readData.bind(session),
        readDataInto = session.readDataInto.bind(session);
      session.readData = async (...args) => {
        await beforeRead();
        return readData(...args);
      };
      session.readDataInto = async (...args) => {
        await beforeRead();
        await readDataInto(...args);
      };
      return session;
    });
    await core.open();
    const { path } = core.harness;
    let made = 0,
      checking = false;
    const names: string[] = [];
    const create = async () => {
      const name = `t${String(made++)}`;
      await core.execute(`CREATE TABLE ${name}(id INTEGER PRIMARY KEY, v INTEGER)`);
      await core.execute(`CREATE INDEX ${name}_v ON ${name}(v)`);
      const rows = String([0, 100, 1_000][int(3)]);
      await core.execute(
        `INSERT INTO ${name} SELECT n, n % 7 FROM generate_series(1, ${rows}) AS x(n)`,
      );
      names.push(name);
    };
    const change = async () => {
      const at = int(names.length),
        name = names[at] ?? "";
      const kind = int(6);
      if (kind < 2 && names.length > 1) {
        names.splice(at, 1);
        await core.execute(`DROP TABLE ${name}`);
        if (checking) reach.reach("DROP TABLE during the check");
      } else if (kind === 2) await create();
      else if (kind === 3)
        await core.execute(`ALTER TABLE ${name} ADD COLUMN c${String(made++)} TEXT`);
      else if (kind === 4) await core.execute(`TRUNCATE ${name}`);
      else await core.execute(`DROP INDEX IF EXISTS ${name}_v`);
    };
    /**
     * Runs a check, and `then` at its `at`th read, which waits for it. Some reads hold a lock that
     * the statements need too: such a read goes on after `BLOCKED_MS`, and they after it.
     */
    const check = async (verifyIndexes: boolean, at: number, then: () => Promise<void>) => {
      let reads = 0,
        side: Promise<void> = Promise.resolve();
      beforeRead = async () => {
        if (reads++ !== at) return;
        beforeRead = () => Promise.resolve();
        side = then();
        let timer: ReturnType<typeof setTimeout> | undefined;
        const blocked = new Promise<void>((resolve) => {
          timer = setTimeout(resolve, BLOCKED_MS);
        });
        await Promise.race([side, blocked]).finally(() => {
          clearTimeout(timer);
        });
      };
      checking = true;
      let report: Awaited<ReturnType<typeof path.checkIntegrity>>;
      try {
        report = await path.checkIntegrity({ verifyIndexes });
      } finally {
        checking = false;
        beforeRead = () => Promise.resolve();
        await side;
      }
      expect(report.issues).toEqual([]);
      expect(report.ok).toBe(true);
      return reads;
    };
    try {
      for (let count = 0; count < 4; count++) await create();
      for (let round = 0; round < 12; round++) {
        await path.quiesce();
        const verifyIndexes = int(2) === 0;
        const reads = await check(verifyIndexes, -1, () => Promise.resolve());
        if (reads === 0) {
          await create();
          continue;
        }
        await check(verifyIndexes, int(reads), async () => {
          for (let count = 1 + int(3); count > 0; count--) await change();
          if (checking) reach.reach(verifyIndexes ? "with the indexes" : "without the indexes");
          await path.quiesce();
        });
      }
    } finally {
      await core.close();
    }
  });
