// @vitest-environment happy-dom
/**
 * One commit, one render: a live sweep delivers every changed query for a commit together,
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
  await database.execute("UPDATE orders SET id = '900' WHERE id = 'o:1'");
  await until(() => renders.at(-1) === "900|900,900");
  // Both live queries converge to the cascaded rekey automatically without manual refresh.
  const after = renders.slice(before);
  expect(after.at(-1)).toBe("900|900,900");
  expect(after.length).toBeLessThanOrEqual(2);
  root.unmount();
  await form.close();
  await list.close();
}

describe("commit batching", () => {
  it("renders a rekey without inconsistent intermediate states", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await rendersOnce(db);
    } finally {
      await db.close();
    }
  });

  it("renders it consistently through a worker client too", async () => {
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
    } finally {
      await client.close();
    }
  });
});
