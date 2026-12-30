// @vitest-environment happy-dom
/**
 * What one commit costs a React tree reading live queries through a worker client: renders,
 * and client-side SQL calls. Counted rather than timed, so a regression that re-renders on an
 * unrelated commit, renders twice for one, or sends the query back to the worker to execute
 * again fails here whatever the machine's speed.
 */
import { createElement } from "react";
import { createRoot } from "react-dom/client";
import { describe, expect, it } from "vitest";
import { connectWorkerClient, type MinnowDatabaseClient } from "@minnowdb/core/client";
import { useLiveQuery, useLiveSelector } from "./index.js";
import { createWorkerFixture, until } from "./worker-fixture.test.fixture.js";

interface Row {
  readonly id: number;
  readonly label: string;
}

/** Gives the channel time to deliver anything a commit could still have caused. */
async function settle(client: MinnowDatabaseClient): Promise<void> {
  await client.describeCatalog();
  await new Promise((resolve) => setTimeout(resolve, 30));
  await client.describeCatalog();
}

describe("live query renders through a worker client", () => {
  it("renders once per visible commit, never for an unrelated one, and never re-executes", async () => {
    (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = false;
    const { createOwnerWorker, locks } = createWorkerFixture();
    const client = connectWorkerClient({
      database: "react-render-counts",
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
    await client.ready();
    await client.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, shelf INTEGER)");
    await client.execute("CREATE TABLE other (id INTEGER PRIMARY KEY, note TEXT)");
    await client.execute(
      "INSERT INTO items VALUES (1, 'a', 1), (2, 'b', 1), (3, 'c', 1), (4, 'z', 2), (5, 'y', 2)",
    );

    let queryCalls = 0;
    const origQuery = client.query.bind(client);
    client.query = (...args: Parameters<typeof client.query>) => {
      queryCalls += 1;
      return origQuery(...args);
    };

    const sql = "SELECT id, label FROM items WHERE shelf = 1 ORDER BY id";
    const list = client.liveQuery<Row>(sql, [], { key: "id" });
    let listRenders = 0;
    let rowRenders = 0;
    let lastLabels = "";
    function List(): ReturnType<typeof createElement> {
      listRenders += 1;
      const snapshot = useLiveQuery(list);
      lastLabels = snapshot.rows.map((row) => row.label).join(",");
      return createElement("span");
    }
    function SecondRow(): ReturnType<typeof createElement> {
      rowRenders += 1;
      useLiveSelector(list, { select: (snapshot) => snapshot.rows.find((row) => row.id === 2) });
      return createElement("span");
    }
    const root = createRoot(document.createElement("div"));
    root.render(createElement("div", null, createElement(List), createElement(SecondRow)));
    await until(() => lastLabels === "a,b,c");
    await settle(client);
    const rendersBefore = { list: listRenders, row: rowRenders };
    queryCalls = 0;

    // A row in the list: the list renders once; the component reading row 2 does not.
    await client.execute("UPDATE items SET label = 'A' WHERE id = 1");
    await until(() => lastLabels === "A,b,c");
    await settle(client);
    expect(listRenders - rendersBefore.list).toBe(1);
    expect(rowRenders - rendersBefore.row).toBe(0);
    expect(queryCalls).toBe(0);

    // An unrelated table commit: no render anywhere, and still nothing re-executed.
    await client.execute("INSERT INTO other VALUES (1, 'unrelated')");
    await settle(client);
    expect(listRenders - rendersBefore.list).toBe(1);
    expect(rowRenders - rendersBefore.row).toBe(0);
    expect(queryCalls).toBe(0);

    // Row 2 itself: both render, once.
    await client.execute("UPDATE items SET label = 'B' WHERE id = 2");
    await until(() => lastLabels === "A,B,c");
    await settle(client);
    expect(listRenders - rendersBefore.list).toBe(2);
    expect(rowRenders - rendersBefore.row).toBe(1);
    expect(queryCalls).toBe(0);

    root.unmount();
    await list.close();
    await client.close();
  });
});
