import { connectWorkerClient } from "@minnowdb/core/client";

function spawn(store: "indexeddb" | "opfs"): Worker {
  const url = new URL("./published-worker.ts", import.meta.url);
  url.searchParams.set("store", store);
  return new Worker(url, { type: "module" });
}

/** Real-storage live-query check over the 1.0 published module worker (IndexedDB and OPFS). */
export async function runLiveCorrectness(store: "indexeddb" | "opfs"): Promise<{
  checked: number;
  deliveries: number;
}> {
  const client = connectWorkerClient({
    database: `live-correctness-${crypto.randomUUID()}`,
    locks: navigator.locks,
    createOwnerWorker: () => spawn(store),
    openBroker: null,
    context: () => ({
      kind: "page",
      visible: true,
      platform: { mobile: false },
      superseded: false,
    }),
    platform: { mobile: false },
  });
  let deliveries = 0;
  let checked = 0;
  const sql = "SELECT id, x, d FROM t ORDER BY x, id LIMIT 2";
  try {
    await client.ready();
    await client.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, x NUMERIC(10,2), d TIMESTAMP)");
    await client.execute("INSERT INTO t VALUES (1, 2, '2026-01-01'), (2, 10, '2026-01-02')");
    const live = client.liveQuery(sql);
    const unsubscribe = live.subscribe(() => {
      if (live.getSnapshot().status === "ready") deliveries += 1;
    });
    try {
      await live.refresh();
      for (const sqlWrite of [
        "INSERT INTO t VALUES (3, 3, '2026-01-03')",
        "UPDATE t SET x = 20 WHERE id = 1",
        "DELETE FROM t WHERE id = 3",
        "DELETE FROM t",
        "INSERT INTO t VALUES (4, -2, '2026-01-04')",
      ]) {
        await client.execute(sqlWrite);
        await live.refresh();
        const snapshot = live.getSnapshot();
        if (snapshot.status !== "ready") {
          throw new Error(`Live query not ready after ${sqlWrite}: ${snapshot.status}`);
        }
        const expected = (await client.query(sql)).rows();
        if (JSON.stringify(snapshot.rows) !== JSON.stringify(expected)) {
          throw new Error(
            `Incorrect live snapshot after ${sqlWrite}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(snapshot.rows)}`,
          );
        }
        if (
          snapshot.rows.some((row) => typeof row.d !== "string" || !row.d.startsWith("2026-01-"))
        ) {
          throw new Error(
            `TIMESTAMP value corrupted across worker boundary: ${JSON.stringify(snapshot.rows)}`,
          );
        }
        const source = (await client.query("SELECT id, x, d FROM t ORDER BY id")).rows();
        const key = source[0]?.id ?? 1;
        for (let repeat = 0; repeat < 2; repeat += 1) {
          const point = (await client.query("SELECT id, x, d FROM t WHERE id = $1", [key])).rows();
          if (JSON.stringify(point) !== JSON.stringify(source.filter((row) => row.id === key))) {
            throw new Error(`Incorrect keyed read after ${sqlWrite}`);
          }
        }
        for (const ranking of [false, true]) {
          const result = (
            await client.query(
              `SELECT id, x, d, SUM(x) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s${ranking ? ", RANK() OVER (ORDER BY id) AS r" : ""} FROM t ORDER BY id`,
            )
          ).rows();
          let total = 0;
          const expectedWindow = source.map((row, index) => {
            total += Number(row.x);
            return {
              ...row,
              s: total.toFixed(2),
              ...(ranking ? { r: index + 1 } : {}),
            };
          });
          const serialize = (value: unknown): string =>
            JSON.stringify(value, (_k, v: unknown) =>
              typeof v === "bigint" ? `${String(v)}n` : v,
            );
          if (serialize(result) !== serialize(expectedWindow)) {
            throw new Error(
              `Incorrect window after ${sqlWrite}: expected ${serialize(expectedWindow)}, got ${serialize(result)}`,
            );
          }
        }
        checked += 1;
      }
    } finally {
      unsubscribe();
      await live.close();
    }
    return { checked, deliveries };
  } finally {
    await client.close();
  }
}

Object.assign(window, { runLiveCorrectness });
const ready = document.querySelector("#ready");
if (ready !== null) ready.textContent = "Live-query tests ready";
