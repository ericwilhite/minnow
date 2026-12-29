/** One tab of an app that creates orders offline and learns their real keys later. */
import {
  connectWorkerClient,
  type KeyChange,
  type MinnowDatabaseClient,
} from "@minnowdb/core/client";

interface Order {
  readonly order_id: number;
  readonly status: string;
}

/** What the page was told, in order: a notice, or a new result with the keys it shows. */
type Told =
  | { readonly notice: readonly KeyChange[] }
  | {
      readonly view: string;
      readonly keys: readonly number[];
      readonly keyChanges: readonly KeyChange[];
      readonly changes: readonly string[];
    };

export class AppTab {
  #db: MinnowDatabaseClient | null = null;
  /** Every owner worker of this tab that runs. */
  readonly #workers = new Set<Worker>();
  readonly told: Told[] = [];
  readonly errors: string[] = [];

  get db(): MinnowDatabaseClient {
    if (this.#db === null) throw new Error("open() first");
    return this.#db;
  }

  async open(store: "indexeddb" | "opfs", database: string): Promise<void> {
    this.#db = connectWorkerClient({
      database,
      locks: navigator.locks,
      createOwnerWorker: () => {
        const url = new URL("./published-worker.ts", import.meta.url);
        url.searchParams.set("store", store);
        const worker = new Worker(url, { type: "module" });
        worker.addEventListener("message", () => this.#workers.add(worker), { once: true });
        return worker;
      },
      openBroker:
        typeof SharedWorker === "function"
          ? () =>
              new SharedWorker(new URL("./published-broker.ts", import.meta.url), {
                type: "module",
                name: `mutable-keys-${database}`,
              }).port
          : null,
      context: () => ({
        kind: "page",
        visible: document.visibilityState === "visible",
        platform: { mobile: false },
        superseded: false,
      }),
      platform: { mobile: false },
    });
    await this.#db.ready();
  }

  async create(): Promise<void> {
    for (const sql of [
      "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, status TEXT)",
      `CREATE TABLE order_items (item_id INTEGER PRIMARY KEY,
        order_id INTEGER REFERENCES orders (order_id) NOT ENFORCED)`,
    ])
      await this.db.execute(sql);
  }

  /** Listens to key changes, and shows the list and the detail of one order. */
  async watch(order: number): Promise<void> {
    await this.db.onKeyChanges((notice) => this.told.push({ notice }), {
      onError: (error) => this.errors.push(String(error)),
    });
    for (const [view, sql, params, options] of [
      [
        "list",
        "SELECT order_id, status FROM orders ORDER BY order_id",
        [],
        { key: "order_id", table: "orders" },
      ],
      [
        "detail",
        "SELECT order_id, status FROM orders WHERE order_id = $1",
        [order],
        { key: "order_id", table: "orders" },
      ],
    ] as const) {
      const live = this.db.liveQuery<Order>(sql, params, options);
      live.subscribe(() => {
        const now = live.getSnapshot();
        if (now.status !== "ready") return;
        this.told.push({
          view,
          keys: now.rows.map((row) => row.order_id),
          keyChanges: now.keyChanges ?? [],
          changes: (now.changes ?? []).map(({ type }) => type),
        });
      });
      await live.refresh();
    }
    this.told.length = 0;
  }

  /** Rows of a query, as plain values. */
  async rows(sql: string, params: readonly number[] = []): Promise<unknown[][]> {
    return (await this.db.query(sql, params)).tuples();
  }
  async run(sql: string, params: readonly number[] = []): Promise<number> {
    return (await this.db.execute(sql, params)).affectedRows ?? 0;
  }
  /**
   * Ends the owner, if this tab has it. Not a worker whose file still loads: the browser says
   * nothing of its end, so the page waits for it as on a slow network.
   */
  kill(): void {
    for (const worker of this.#workers) worker.terminate();
  }
}

declare global {
  interface Window {
    app: AppTab;
  }
}
window.app = new AppTab();
const ready = document.querySelector("#ready");
if (ready !== null) ready.textContent = "Mutable-key tab ready";
