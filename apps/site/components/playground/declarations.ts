/**
 * What the editor is told about this page.
 *
 * The packages' own `.d.ts` files describe `Kysely<DB>` and `MinnowDatabaseClient`;
 * they cannot name *this* schema, because the playground's declaration is a value in this
 * repository rather than a published type. So the type generator ships `lib/dataset/schema.ts`
 * to the editor as a module of its own, `./schema`, and the ambient file below derives everything
 * from it: the Kysely `DB` table by table (so each table's one-line description survives as
 * hover text) and the 1.0 worker client.
 */
import { PLAYGROUND_DATABASE } from "@/lib/dataset/load";
import type { TableSpec } from "@/lib/dataset/retail";

export function playgroundDeclarations(tables: readonly TableSpec[]): string {
  const rows = tables.map(
    (table) => `  /** ${table.description} */\n  ${table.name}: RetailTables["${table.name}"];`,
  );

  return `/** The declaration the database was migrated from; a snippet may import it from "./schema" too. */
type RetailSchema = typeof import("./schema").retailDefinition;
type RetailTables = import("@minnowdb/kysely").InferKyselyDatabase<RetailSchema>;

/**
 * The playground's database, as Kysely sees it. Every table below was created from
 * the same declaration, so a column that autocompletes here exists in storage.
 */
interface DB {
${rows.join("\n")}
}

/** Kysely over the database this page built. Start with \`db.selectFrom("orders")\`. */
declare const db: import("kysely").Kysely<DB>;

/**
 * The 1.0 worker client underneath: parameterized SQL queries, transactions, catalog
 * inspection, live queries, and snapshots. Try \`database.query("SELECT * FROM stores LIMIT 5")\`.
 */
declare const database: import("@minnowdb/core/client").MinnowDatabaseClient;
`;
}

export const SETUP_SNIPPET = `import { connectNativeWorkerClient } from "@minnowdb/core/client";
import { createKysely } from "@minnowdb/kysely";
import { retailDefinition } from "./schema";

// minnow-worker.ts calls installNativeOwnerWorker(...) from "@minnowdb/core/worker/auto"
const database = connectNativeWorkerClient({
  database: "${PLAYGROUND_DATABASE}",
  locks: navigator.locks,
  openBroker: null,
  createOwnerWorker: () =>
    new Worker(new URL("./minnow-worker.ts", import.meta.url), { type: "module" }),
  context: () => ({
    kind: "page",
    visible: document.visibilityState !== "hidden",
    platform: { mobile: false },
    superseded: false,
  }),
  platform: { mobile: false },
});
await database.ready();
await database.migrate(retailDefinition);

const db = createKysely({ driver: database, schema: retailDefinition });`;
