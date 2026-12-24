/**
 * A snapshot transfer started right after a refused import.
 *
 * The law: the refused import has ended for its caller, so the next `importSnapshot()` or
 * `exportSnapshot()` is a new transfer and is answered for its own bytes. The errors page keeps
 * `MINNOW_SNAPSHOT_HANDLE` for a transfer whose connection changed: "Start a new transfer". This
 * one is new.
 *
 * The owner answers the import and then resets its connections, in two messages. Over a real
 * port the caller runs between them, so its next open is sent on the ending connection and
 * resent on the next one. Each case checks that this order really happened.
 */
import { expect, it } from "vitest";
import { snapshotOwner } from "./snapshot-owner-support.js";

it.each([
  ["OPFS", "import"],
  ["OPFS", "refused import"],
  ["OPFS", "export"],
  ["IndexedDB", "import"],
  ["IndexedDB", "refused import"],
  ["IndexedDB", "export"],
] as const)(
  "a transfer started right after a refused import runs: %s, %s",
  async (kind, next) => {
    const owner = await snapshotOwner(kind, `after-refusal-${kind}-${next.replace(" ", "-")}`);
    try {
      const client = await owner.current.connect();
      const count = async (): Promise<unknown> =>
        (await client.query("SELECT count(*)::INT AS c FROM kept")).rows();
      await client.query("CREATE TABLE kept (id INT PRIMARY KEY)");
      await client.query("INSERT INTO kept VALUES (1), (2)");
      const good = await client.exportSnapshot();
      await client.query("INSERT INTO kept VALUES (3)");
      const bad = good.slice();
      bad[64] = (bad[64] ?? 0) ^ 0xff;

      let started = false;
      let resetAfterStart = 0;
      client.onConnectionReset = () => {
        if (started) resetAfterStart++;
        void owner.current.reconnect(client);
      };
      await expect(client.importSnapshot(bad)).rejects.toMatchObject({
        code: "MINNOW_SNAPSHOT_FORMAT",
      });
      started = true;
      if (next === "export") {
        expect((await client.exportSnapshot()).length).toBeGreaterThan(0);
        expect(await count()).toEqual([[3]]);
      } else if (next === "refused import") {
        await expect(client.importSnapshot(bad)).rejects.toMatchObject({
          code: "MINNOW_SNAPSHOT_FORMAT",
        });
        expect(await count()).toEqual([[3]]);
      } else {
        await client.importSnapshot(good);
        // The import replaced the database, so this client's own one is gone.
        const fresh = await owner.current.connect();
        const rows = (await fresh.query("SELECT count(*)::INT AS c FROM kept")).rows();
        expect(rows).toEqual([[2]]);
      }
      expect(resetAfterStart).toBeGreaterThan(0);
    } finally {
      await owner.close();
    }
  },
  20_000,
);
