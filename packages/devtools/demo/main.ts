/**
 * Manual and browser-test fixture for the devtools panel: a small in-memory database, a host page
 * that must stay interactive while the panel is open, and the panel itself mounted over it.
 *
 * Serve the repository root with vite and open /packages/devtools/demo/.
 */
import { column, MinnowDatabase, schema, table } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { mountMinnowDevtools, type DevtoolsTheme } from "@minnowdb/devtools";

const people = table("people", {
  name: column.string().unique(),
  score: column.number(),
  city: column.string().nullable(),
});
const orders = table("orders", {
  order_id: column.number().unique(),
  person: column.string().references("people", "name"),
  total: column.number(),
});
const demoSchema = schema([people, orders]);

const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
await database.migrate(demoSchema);

await database.insert("people", [
  { name: "Ada", score: 10, city: "London" },
  { name: "Grace", score: 20, city: "DC" },
  { name: "Katherine", score: 30, city: null },
]);
await database.insert("orders", [
  { order_id: 1, person: "Ada", total: 12.5 },
  { order_id: 2, person: "Ada", total: 7.5 },
  { order_id: 3, person: "Grace", total: 40 },
]);
await database.execute("CREATE UNIQUE INDEX people_by_city_score ON people(city ASC, score DESC)");

// Everything the rail and the editors know how to show beyond columns: a view, an enum column, a
// generated column, a NUMERIC domain, a CHECK, and a trigger. The FK from orders to people is
// declared above; this table adds one to orders, so a row can be followed two hops.
await database.execute(
  "CREATE VIEW big_orders AS SELECT order_id, person, total FROM orders WHERE total > 10",
);
await database.execute("CREATE TYPE shipment_state AS ENUM ('packed', 'shipped', 'delivered')");
await database.execute(
  "CREATE TABLE shipments (" +
    "shipment_id INTEGER PRIMARY KEY, " +
    "order_id DOUBLE PRECISION NOT NULL REFERENCES orders(order_id), " +
    "state shipment_state NOT NULL DEFAULT 'packed', " +
    "weight_kg NUMERIC(6,2) NOT NULL CHECK (weight_kg > 0), " +
    "weight_g NUMERIC GENERATED ALWAYS AS (weight_kg * 1000) STORED, " +
    "packed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)",
);
await database.execute(
  "CREATE TRIGGER shipments_audit AFTER INSERT ON shipments FOR EACH ROW BEGIN " +
    "UPDATE orders SET total = total WHERE order_id = NEW.order_id; END",
);
await database.execute(
  "INSERT INTO shipments (shipment_id, order_id, state, weight_kg) VALUES " +
    "(1, 1, 'shipped', 1.25), (2, 3, 'packed', 12.5)",
);

/**
 * A wide, keyless table and a big keyed one, so the explorer's two hard cases — no cursor to page
 * with, and far more rows than fit in the DOM — are both reachable from the demo.
 */
const wideColumnNames = Array.from(
  { length: 40 },
  (_, index) => `metric_${String(index).padStart(2, "0")}`,
);
await database.execute(
  `CREATE TABLE readings (sensor TEXT NOT NULL, ${wideColumnNames.map((n) => `${n} DOUBLE PRECISION NOT NULL`).join(", ")})`,
);

const bulk = Number(new URLSearchParams(location.search).get("rows") ?? "20000");
await database.execute(
  "CREATE TABLE events (event_id INTEGER PRIMARY KEY, kind TEXT NOT NULL, amount DOUBLE PRECISION NOT NULL, note TEXT, at TIMESTAMPTZ NOT NULL)",
);
await database.execute(
  "CREATE TABLE notes (note_id INTEGER PRIMARY KEY, body TEXT NOT NULL, written_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP)",
);
await database.insert("notes", [{ note_id: 1, body: "the first note" }]);

const kinds = ["created", "paid", "shipped", "refunded", "cancelled"];
const batchSize = 5000;
for (let start = 0; start < bulk; start += batchSize) {
  const count = Math.min(batchSize, bulk - start);
  const rows = Array.from({ length: count }, (_, offset) => {
    const index = start + offset;
    return {
      event_id: index,
      kind: kinds[index % kinds.length] ?? "created",
      amount: Math.round((index % 997) * 13.5 * 100) / 100,
      note: index % 11 === 0 ? null : `note ${String(index % 250)}`,
      at: new Date(Date.UTC(2026, 0, 1 + (index % 28))),
    };
  });
  await database.insert("events", rows);
}

const readingRows = Array.from({ length: 200 }, (_, index) => {
  const row: Record<string, number | string> = { sensor: `sensor ${String(index % 12)}` };
  for (const colName of wideColumnNames) row[colName] = Math.round(Math.sin(index) * 1000) / 10;
  return row;
});
await database.insert("readings", readingRows);

const devtools = mountMinnowDevtools(database, {
  corner: "bottom-right",
  defaultOpen: true,
  initialQuery: "SELECT name, score, city FROM people ORDER BY score DESC",
});

// What a host page with its own light/dark switch does: the panel repaints where it stands, so
// nothing in it is lost. Both palettes are reachable without changing the operating system.
const themeSelect = document.querySelector<HTMLSelectElement>("#theme");
themeSelect?.addEventListener("change", () => {
  devtools.setTheme(themeSelect.value === "" ? "system" : (themeSelect.value as DevtoolsTheme));
});

const log = document.querySelector("#log");
let clicks = 0;
document.querySelector("#ping")?.addEventListener("click", () => {
  clicks += 1;
  if (log !== null) log.textContent = `host page clicks: ${String(clicks)}`;
});

// Exposed so browser tests can drive the panel without reaching into the shadow root.
Object.assign(window, { devtools, database });
