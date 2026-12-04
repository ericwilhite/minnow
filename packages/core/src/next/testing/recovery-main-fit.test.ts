/**
 * An intact store a supported writer produced opens (#70 round 13 review, P1a and P1b).
 *
 * Law: recovery replays committed transactions and discards a torn tail (format/log-frame.ts:
 * `commit` is called only for a complete, validated transaction). Under a memory cap it may refuse
 * the open with a typed 53200 (`ReplayMemoryError`) only when the committed state it must hold does
 * not fit (memory/governor.ts rules 2/3; docs/engine/memory.mdx "Opening after a crash"). Never for
 * the frames of a transaction it will discard, and never for arrays the step does not build.
 *
 * - Torn multipart prefix: one 36 MiB transaction over six tables, cut by power loss after its
 *   28th frame. The prefix has no commit marker, so recovery opens the acknowledged row alone. Round
 *   13 charged the prefix's frame copies as they arrived and refused at 24 MiB (21.9 MiB needed).
 *   The same transaction complete still refuses at 24 MiB, and opens on the same store at 96 MiB.
 * - Safe BIGINT row: one committed row of 1,024 non-null BIGINTs (values 0…1023). Round 13 quoted a
 *   NULL bitmap and a widened int64 array per column that a safe non-null vector never makes, and
 *   refused at 40 MiB (36.6 MiB needed).
 */
import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { ProtocolClient } from "../owner/client.js";
import { openNativeOwner } from "../owner/native-boot.js";
import type { SimDisk } from "../storage/sim-disk.js";
import {
  autocommit,
  batch,
  BIG,
  column,
  Harness,
  INT,
  ints,
  powerLossImage,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";

const MiB = 1 << 20;

interface Opened {
  readonly rows: unknown[][];
  readonly error: unknown;
}

/** Opens a fork of `image` natively at `capMiB`, runs `sql` and closes; nothing held after. */
async function open(image: SimDisk, capMiB: number, sql: string): Promise<Opened> {
  const h = new Harness("strict", "sim", undefined, powerLossImage(image));
  let owner;
  try {
    owner = await openNativeOwner({ backend: h.backend, memoryLimitBytes: capMiB * MiB });
  } catch (error) {
    return { rows: [], error };
  }
  const ports = new MessageChannel();
  const raw = new ProtocolClient();
  owner.accept(ports.port2);
  try {
    await raw.connect(ports.port1);
    const client = new MinnowDatabaseClient(raw, { ready: Promise.resolve() });
    const rows = (await client.query(sql)).tuples().map((row) => row.map(Number));
    return { rows, error: null };
  } finally {
    raw.close();
    ports.port1.close();
    ports.port2.close();
    await owner.close();
    expect(owner.governor.usedBytes, "the closed owner holds nothing").toBe(0);
  }
}

it("opens past a torn multipart prefix whose frames would not fit; refuses the same transaction complete", async () => {
  const h = new Harness("strict", "sim", undefined, undefined, { logRecycleBytes: 1 << 30 });
  let part = 0,
    armed = false,
    torn: SimDisk | null = null;
  const openSession = h.backend.open.bind(h.backend);
  h.backend.open = async (lease) => {
    const session = await openSession(lease);
    const append = session.appendLog.bind(session);
    session.appendLog = async (bytes) => {
      const offset = await append(bytes);
      if (armed && ++part === 28) {
        await session.flushLog();
        torn = powerLossImage(h.disk);
      }
      return offset;
    };
    return session;
  };
  const path = await h.open();
  const tables: number[] = [];
  for (let t = 0; t < 6; t++)
    await autocommit(path, async (s) => {
      const created = await s.changeCatalog({
        kind: "createTable",
        table: tableInput(`t${String(t)}`, [column("id", INT), column("v", TEXT)], {
          primaryKey: null,
        }),
      });
      tables.push(created.id ?? -1);
    });
  await autocommit(path, (s) =>
    s.table(tables[0] ?? -1).insert(batch(ints([123]), texts(["acked"])), null),
  );
  const ids = Array.from({ length: 96 }, (_, k) => k);
  const values = texts(ids.map((k) => String(k).padEnd(64 * 1024, "x")));
  armed = true;
  await autocommit(path, async (s) => {
    for (const t of tables) await s.table(t).insert(batch(ints(ids), values), null);
  });
  armed = false;
  expect(part, "the transaction spans more than 28 frames").toBeGreaterThan(28);
  const complete = powerLossImage(h.disk);
  await h.close();
  // Set by the append hook above, which the compiler cannot see.
  const image = torn as SimDisk | null;
  if (image === null) throw new Error("no torn image");
  const prefix = await open(image, 24, "SELECT id FROM t0 ORDER BY id");
  expect(prefix.error, "a prefix with no commit marker is discarded, not charged").toBeNull();
  expect(prefix.rows).toEqual([[123]]);
  for (let t = 1; t < 6; t++)
    expect((await open(image, 24, `SELECT id FROM t${String(t)}`)).rows).toEqual([]);
  // Complete, it is committed state: refused typed at 24 MiB, read whole at 96.
  const refused = await open(complete, 24, "SELECT id FROM t1 ORDER BY id");
  expect(refused.error).toMatchObject({ sqlState: "53200", code: "MINNOW_MEMORY_ADMISSION" });
  const whole = await open(complete, 96, "SELECT id FROM t1 ORDER BY id");
  expect(whole.error).toBeNull();
  expect(whole.rows).toEqual(ids.map((id) => [id]));
}, 120_000);

it("opens a committed row of 1,024 safe non-null BIGINTs at 40 MiB", async () => {
  let hold = false,
    release = (): void => undefined;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const h = new Harness("strict", "sim", undefined, undefined, {
    logRecycleBytes: 1 << 30,
    beforeFlushPublish: () => (hold ? gate : Promise.resolve()),
  });
  const path = await h.open();
  const width = 1024;
  const range = Array.from({ length: width }, (_, k) => k);
  let table = -1;
  await autocommit(path, async (s) => {
    const created = await s.changeCatalog({
      kind: "createTable",
      table: tableInput(
        "w",
        range.map((k) => column(`c${String(k)}`, BIG, false)),
        { primaryKey: null },
      ),
    });
    table = created.id ?? -1;
  });
  hold = true;
  await autocommit(path, (s) =>
    s.table(table).insert(batch(...range.map((k) => ints([k], BIG))), null),
  );
  const image = powerLossImage(h.disk);
  hold = false;
  release();
  await h.close();
  const opened = await open(image, 40, `SELECT c0, c${String(width - 1)} FROM w`);
  expect(opened.error, "a main-fit cap is not refused").toBeNull();
  expect(opened.rows).toEqual([[0, width - 1]]);
}, 120_000);
