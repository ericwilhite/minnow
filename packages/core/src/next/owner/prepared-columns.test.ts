import { afterEach, describe, expect, it, vi } from "vitest";
import { MemoryBackend } from "../storage/memory-store.js";
import { MinnowDatabase } from "./database.js";
import { LocalPort } from "./local-channel.js";

/**
 * A prepared statement's executions send `knownColumnsVersion` once the client holds its output
 * columns at a committed catalog version, so the owner leaves them out of the reply
 * (server.ts `#columnsFor`). A catalog change must always bring them back.
 */
describe("prepared statement column metadata", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("omits repeated columns until the catalog changes", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const sent: Array<Record<string, unknown>> = [];
    const original = Object.getOwnPropertyDescriptor(LocalPort.prototype, "postMessage")?.value as (
      this: LocalPort,
      message: unknown,
      transfer?: Transferable[],
    ) => void;
    vi.spyOn(LocalPort.prototype, "postMessage").mockImplementation(function (
      this: LocalPort,
      message,
      transfer,
    ) {
      sent.push(message as Record<string, unknown>);
      original.call(this, message, transfer);
    });
    const run = async (statement: { query(params: number[]): Promise<unknown> }) => {
      sent.length = 0;
      const result = (await statement.query([2])) as {
        columns: ReadonlyArray<{ name: string }>;
        rows(): unknown[];
      };
      const request = sent.find((message) => message.t === "statement");
      const done = sent.find((message) => message.t === "done");
      return {
        names: result.columns.map((column) => column.name),
        rows: result.rows(),
        knownColumnsVersion: request?.knownColumnsVersion,
        wireColumns: done?.columns,
      };
    };
    try {
      await database.execute("CREATE TABLE items (id INT PRIMARY KEY, label TEXT NOT NULL)");
      await database.execute("INSERT INTO items VALUES (1, 'alpha'), (2, 'beta')");
      const statement = await database.prepare("SELECT * FROM items WHERE id = $1");

      const first = await run(statement);
      expect(first).toMatchObject({
        names: ["id", "label"],
        rows: [{ id: 2, label: "beta" }],
        knownColumnsVersion: -1,
      });
      expect(first.wireColumns).not.toBeNull();

      const second = await run(statement);
      expect(second).toMatchObject({
        names: ["id", "label"],
        rows: [{ id: 2, label: "beta" }],
        wireColumns: null,
      });
      expect(second.knownColumnsVersion).toBeGreaterThanOrEqual(0);

      // Committed DDL: the owner sends the new columns, and the client caches those instead.
      await database.execute("ALTER TABLE items ADD COLUMN extra INT DEFAULT 7");
      const afterDdl = await run(statement);
      expect(afterDdl).toMatchObject({
        names: ["id", "label", "extra"],
        rows: [{ id: 2, label: "beta", extra: 7 }],
      });
      expect(afterDdl.wireColumns).not.toBeNull();
      const cachedAgain = await run(statement);
      expect(cachedAgain).toMatchObject({
        names: ["id", "label", "extra"],
        rows: [{ id: 2, label: "beta", extra: 7 }],
        wireColumns: null,
      });

      // Uncommitted DDL: a transaction's own prepared statement sees its columns, and they are
      // never cached, so after the rollback every execution shows the committed columns.
      await database
        .transaction(async (tx) => {
          await tx.execute("ALTER TABLE items ADD COLUMN temp_col TEXT DEFAULT 'x'");
          const inside = await tx.prepare("SELECT * FROM items WHERE id = $1");
          const insideFirst = await run(inside);
          const insideSecond = await run(inside);
          for (const execution of [insideFirst, insideSecond]) {
            expect(execution.names).toEqual(["id", "label", "extra", "temp_col"]);
            expect(execution.knownColumnsVersion).toBe(-1);
          }
          throw new Error("roll back");
        })
        .catch((error: unknown) => {
          if (!(error instanceof Error) || error.message !== "roll back") throw error;
        });
      const afterRollback = await run(statement);
      expect(afterRollback).toMatchObject({
        names: ["id", "label", "extra"],
        rows: [{ id: 2, label: "beta", extra: 7 }],
      });

      // A later committed change that reuses nothing from the rolled-back one.
      await database.execute("ALTER TABLE items RENAME COLUMN label TO name");
      const afterRename = await run(statement);
      expect(afterRename.names).toEqual(["id", "name", "extra"]);
      expect(afterRename.rows).toEqual([{ id: 2, name: "beta", extra: 7 }]);
      statement.close();
    } finally {
      await database.close();
    }
  });
});
