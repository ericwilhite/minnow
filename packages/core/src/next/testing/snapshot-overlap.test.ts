/**
 * Every order of three requests on one client, imports and exports among them, sent in one task or
 * a task apart, in the page and in a worker, while a relaxed commit is not stored yet (an import
 * waits for it before it reserves the database).
 *
 * Law:
 * - owner/api.ts: every request resolves or rejects, `close()` included.
 * - Docs, snapshots: an import that fails leaves the database as it was, and the database goes on.
 *   One that succeeds replaces it. Only another transfer or a close stands in its way.
 */
import { beforeEach, expect, it, vi } from "vitest";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { FullStorageWorld } from "./full-storage.test-support.js";

vi.setConfig({ testTimeout: 120_000 });
beforeEach(() => {
  vi.spyOn(console, "error").mockImplementation(() => undefined);
});

const NEW = [70, 71];
const task = () => new Promise<void>((resolve) => setTimeout(resolve, 0));
const ids = async (db: MinnowDatabaseClient): Promise<number[]> =>
  (await db.query<{ id: number }>("SELECT id FROM t ORDER BY id")).rows().map((row) => row.id);

type Outcome = "ok" | "no answer" | Error;
async function answered(work: Promise<unknown>): Promise<Outcome> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      work.then(
        () => "ok" as const,
        (error: unknown) => (error instanceof Error ? error : new Error(String(error))),
      ),
      new Promise<"no answer">((resolve) => {
        timer = setTimeout(() => resolve("no answer"), 5_000);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

const REQUESTS = ["import", "export", "export read slowly", "insert", "read", "close"] as const;
type Request = (typeof REQUESTS)[number];

async function send(
  db: MinnowDatabaseClient,
  request: Request,
  id: number,
  bytes: Uint8Array,
): Promise<unknown> {
  switch (request) {
    case "import":
      return db.importSnapshot(bytes);
    case "export":
      return db.exportSnapshot();
    case "export read slowly": {
      const parts = db.exportSnapshotStream();
      await parts.next();
      await task();
      await task();
      return parts.return();
    }
    case "insert":
      return db.execute(`INSERT INTO t VALUES (${String(id)})`);
    case "read":
      return ids(db);
    case "close":
      return db.close();
  }
}

const orders = REQUESTS.flatMap((a) =>
  REQUESTS.flatMap((b) => REQUESTS.map((c) => [a, b, c] as const)),
).filter((order) => order.includes("import"));

const cases = (["page", "worker"] as const).flatMap((kind) =>
  [false, true].map((apart) => ({ kind, sent: apart ? "a task apart" : "in one task", apart })),
);
it.each(cases)(
  "answers every request and goes on, in every order ($kind, sent $sent)",
  async ({ kind, apart }) => {
    const source = await new FullStorageWorld({ store: "OPFS", durability: "strict" }).page();
    await source.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    for (const id of NEW) await source.execute(`INSERT INTO t VALUES (${String(id)})`);
    const bytes = await source.exportSnapshot();
    await source.close();

    const seen = { imported: 0, refusedByExport: 0, refusedByImport: 0, wentOn: 0 };
    for (const order of orders) {
      const label = order.join(", ");
      const world = new FullStorageWorld({ store: "OPFS", durability: "relaxed" });
      const db: MinnowDatabaseClient = kind === "page" ? await world.page() : world.tab().db;
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
      await db.execute("INSERT INTO t VALUES (1)");
      const sent: Array<Promise<Outcome>> = [];
      for (const [at, request] of order.entries()) {
        sent.push(answered(send(db, request, 10 + at, bytes)));
        if (apart) await task();
      }
      const outcomes = await Promise.all(sent);
      const all = `${label}: ${outcomes.map(String).join(" | ")}`;
      expect(outcomes, all).not.toContain("no answer");
      const imports = outcomes.filter((_, at) => order[at] === "import");
      const succeeded = imports.filter((outcome) => outcome === "ok").length;
      if (succeeded > 0) seen.imported++;
      for (const outcome of imports) {
        if (String(outcome).includes("active snapshot")) seen.refusedByExport++;
        // Refused at once, or stopped as it waited for the relaxed commit: nothing took effect.
        if (/replacement|nothing took effect/u.test(String(outcome))) seen.refusedByImport++;
      }
      // Another import is refused beside the first, never both.
      if (order.every((each) => !each.startsWith("export") && each !== "close"))
        expect(succeeded, all).toBeGreaterThan(0);
      const rows = [1];
      for (const [at, request] of order.entries())
        if (request === "insert" && outcomes[at] === "ok") rows.push(10 + at);
      if (succeeded === 0 && !order.includes("close")) {
        let read: number[] = [];
        expect(await answered(ids(db).then((found) => (read = found))), all).toBe("ok");
        expect(read, all).toEqual(rows);
        expect(await answered(db.exportSnapshot()), `${all}: an export`).toBe("ok");
        seen.wentOn++;
      }
      expect(await answered(db.close()), `${all}: close`).not.toBe("no answer");
      const again = await world.page();
      expect(await ids(again), `${all}: a fresh open`).toEqual(succeeded > 0 ? NEW : rows);
      await again.close();
    }
    expect(seen.imported).toBeGreaterThan(10);
    expect(seen.wentOn).toBeGreaterThan(5);
    expect(seen.refusedByExport).toBeGreaterThan(5);
    if (!apart) expect(seen.refusedByImport).toBeGreaterThan(2);
  },
);
