/**
 * Rows read through an index, beside operators that hold most of the free memory.
 *
 * `IndexFetch` reads the rows of a batch of index entries page by page when there is room, and one
 * by one when there is not (exec/index-access.ts). Room can run out in the middle: a page's bytes
 * are read, and then its lease does not fit where the scan keeps it (`ReadStepBoundaryError`). The
 * law: that is a reason to read the rest one by one, never to fail the statement.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const CHATS = 5_000;
const MESSAGES = 50_000;
const chatOf = (message: number) => 1 + ((message * 7919) % CHATS);

let core: StorageCore;
/** The newest message of each chat. */
const newest = new Map<number, number>();
beforeAll(async () => {
  for (let message = 1; message <= MESSAGES; message++) newest.set(chatOf(message), message);
  core = await new StorageCore().open();
  for (const statement of [
    "CREATE TABLE chat(id INT PRIMARY KEY, updated INT NOT NULL)",
    "CREATE TABLE m(id INT PRIMARY KEY, chat INT NOT NULL, at INT NOT NULL, author INT NOT NULL, body TEXT NOT NULL)",
    `INSERT INTO chat SELECT g, g * 7919 % ${String(CHATS)} FROM generate_series(1, ${String(CHATS)}) AS x(g)`,
    `INSERT INTO m SELECT g, 1 + (g::bigint * 7919 % ${String(CHATS)})::int, g, 1 + g % 500, 'message ' || md5(g::text)
     FROM generate_series(1, ${String(MESSAGES)}) AS x(g)`,
    "CREATE INDEX m_chat ON m(chat)",
    "CREATE INDEX chat_updated ON chat(updated)",
  ])
    await core.execute(statement);
  await core.harness.path.recycleLog();
  core.useStoredStatistics();
}, 120_000);
afterAll(async () => {
  await core.close();
});

describe("rows read through an index", () => {
  it.each(
    [64, 128, 256].flatMap((mebibytes) =>
      [5, 10, 20, 40].map((limit) => [mebibytes, limit] as const),
    ),
  )("are read one by one when a page does not fit (%i MiB, %i keys)", async (mebibytes, limit) => {
    const result = await core.execute(
      `SELECT c.id, x.id AS message, x.body FROM chat c
       LEFT JOIN LATERAL (SELECT id, body FROM m WHERE m.chat = c.id ORDER BY at DESC LIMIT 1) x ON true
       ORDER BY c.updated DESC LIMIT ${String(limit)}`,
      [],
      undefined,
      new Governor(mebibytes * 1024 * 1024),
    );
    if (!("batches" in result)) throw new Error("no rows");
    const rows = oracleRows(result);
    expect(rows).toHaveLength(limit);
    for (const row of rows) expect(row.message).toBe(newest.get(Number(row.id)));
  });
});
