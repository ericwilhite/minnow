import { PGlite } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { DEFAULT_RESULT_WINDOW_BYTES } from "../owner/protocol.js";
import { publicOwner } from "./public-owner.test.fixture.js";

it("reports PostgreSQL's SQLSTATE for malformed UTF-8 in raw batch slots", async () => {
  const pg = await PGlite.create();
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE t (id INT, s TEXT, n NUMERIC(6,2))");
    const write = (
      column: string,
      [first, second]: readonly [string, string],
      ids: readonly [number | string, number],
      validity: Uint32Array | null = null,
    ) =>
      owner.client.send({
        t: "write",
        session: 0,
        table: "t",
        op: "insert",
        names: ["id", column],
        columns: [
          { kind: "values", values: ids },
          {
            kind: "utf8",
            bytes: Uint8Array.from(Buffer.from(first + second, "hex")),
            offsets: Int32Array.of(0, first.length / 2, (first.length + second.length) / 2),
            validity,
          },
        ],
        rowCount: 2,
        returning: null,
        ignoreConflicts: false,
        result: { windowBytes: DEFAULT_RESULT_WINDOW_BYTES, frameRows: null, wantRows: false },
      }).promise;

    // A null slot's bytes are ignored. Valid 2-, 3- and 4-byte sequences survive unchanged.
    await write("s", ["c3a9e282acf09f9880", "ff"], [1, 2], Uint32Array.of(1));
    for (const [column, parts, invalidAt] of [
      ["s", ["6f6b", "61ff"], 1],
      ["s", ["c3", "a9"], 0], // Valid together, malformed when split across slots.
      ["s", ["6f6b", "e08080"], 1], // Overlong three-byte form.
      ["n", ["312e35", "31ff"], 1],
    ] as const) {
      // convert_from checks the raw bytes in PostgreSQL without a JS UTF-8 round trip.
      await expect(
        pg.query("SELECT convert_from(decode($1, 'hex'), 'UTF8')", [parts[invalidAt]]),
      ).rejects.toMatchObject({ code: "22021" });
      // Like the binder's NUL check, encoding validation precedes integer conversion.
      await expect.soft(write(column, parts, ["bad integer", 4])).rejects.toMatchObject({
        name: "ParameterBindError",
        code: "MINNOW_PARAMETER_BIND",
        sqlState: "22021",
        message: `column "${column}", row ${String(invalidAt + 1)}: invalid byte sequence for encoding "UTF8"`,
      });
    }
    expect((await db.query("SELECT id, s FROM t ORDER BY id")).tuples()).toEqual([
      [1, "é€😀"],
      [2, null],
    ]);
  } finally {
    await owner.close();
    await pg.close();
  }
});
