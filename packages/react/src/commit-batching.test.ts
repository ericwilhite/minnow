// @vitest-environment happy-dom
/**
 * One commit, one render: the changed results of a commit come together (live-queries.mdx),
 * so a component reading several queries never renders a state where some reflect the commit
 * and others do not — the rekey case, where a form and a list would otherwise disagree on a key.
 */
import { createElement } from "react";
import { createRoot } from "react-dom/client";
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "@minnowdb/core";
import { connectWorkerClient } from "@minnowdb/core/client";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { useLiveQuery } from "./index.js";
import { createWorkerFixture, until } from "./worker-fixture.test.fixture.js";

interface Row {
  readonly id: string;
}

type Database = Pick<MinnowDatabase, "execute" | "liveQuery">;

/** Results that are ready 200 ms after the first of their commit come later (live-queries.mdx). */
const turnsWithin = (ms: number): number => 1 + Math.floor(ms / 200);

async function rendersOnce(database: Database): Promise<void> {
  (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = false;
  await database.execute("CREATE TABLE orders (id TEXT PRIMARY KEY, note TEXT)");
  await database.execute(
    "CREATE TABLE lines (id TEXT PRIMARY KEY, order_id TEXT REFERENCES orders(id) ON UPDATE CASCADE)",
  );
  await database.execute("INSERT INTO orders VALUES ('o:1', 'a')");
  await database.execute("INSERT INTO lines VALUES ('l1', 'o:1'), ('l2', 'o:1')");
  const form = database.liveQuery<Row>("SELECT id FROM orders ORDER BY id");
  const list = database.liveQuery<Row>("SELECT order_id AS id FROM lines ORDER BY id");
  const renders: string[] = [];
  function View(): ReturnType<typeof createElement> {
    const order = useLiveQuery(form);
    const lines = useLiveQuery(list);
    renders.push(
      `${order.rows.map((row) => row.id).join(",")}|${lines.rows.map((row) => row.id).join(",")}`,
    );
    return createElement("span");
  }
  const root = createRoot(document.createElement("div"));
  root.render(createElement(View));
  await until(() => renders.at(-1) === "o:1|o:1,o:1");
  const before = renders.length;
  const start = performance.now();
  await database.execute("UPDATE orders SET id = '900' WHERE id = 'o:1'");
  await until(() => renders.at(-1) === "900|900,900");
  expect(renders.length - before).toBeLessThanOrEqual(turnsWithin(performance.now() - start));
  root.unmount();
  await form.close();
  await list.close();
}

/** A page of many live queries: one render for each commit that changes them all. */
async function manyRenderOnce(database: Database): Promise<void> {
  (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = false;
  await database.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, n INTEGER)");
  await database.execute("INSERT INTO items SELECT i, 0 FROM generate_series(1, 14) AS g(i)");
  const queries = Array.from({ length: 14 }, (_, at) =>
    database.liveQuery<{ n: number }>("SELECT n FROM items WHERE id = $1", [at + 1]),
  );
  const renders: string[] = [];
  function View(): ReturnType<typeof createElement> {
    const shown = queries.map((query) => useLiveQuery(query).rows[0]?.n ?? "-");
    renders.push(shown.join(""));
    return createElement("span");
  }
  const root = createRoot(document.createElement("div"));
  root.render(createElement(View));
  await until(() => renders.at(-1) === "0".repeat(14));
  for (let n = 1; n <= 3; n++) {
    renders.length = 0;
    const start = performance.now();
    await database.execute("UPDATE items SET n = n + 1");
    await until(() => renders.at(-1) === String(n).repeat(14));
    expect(renders.length).toBeLessThanOrEqual(turnsWithin(performance.now() - start));
  }
  root.unmount();
  for (const query of queries) await query.close();
}

describe("commit batching", () => {
  it("renders once for a rekey, and once for fourteen queries", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await rendersOnce(db);
      await manyRenderOnce(db);
    } finally {
      await db.close();
    }
  });

  it("does so through a worker client too", async () => {
    const { createOwnerWorker, locks } = createWorkerFixture();
    const client = connectWorkerClient({
      database: "react-commit-batching",
      locks,
      createOwnerWorker,
      openBroker: null,
      platform: { mobile: false },
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      announcements: false,
    });
    try {
      await client.ready();
      await rendersOnce(client);
      await manyRenderOnce(client);
    } finally {
      await client.close();
    }
  });
});
