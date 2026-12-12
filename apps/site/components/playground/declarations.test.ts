import { describe, expect, it } from "vitest";
import { retailSchema } from "@/lib/dataset/retail";
import { PLAYGROUND_DATABASE } from "@/lib/dataset/load";
import { SETUP_SNIPPET, playgroundDeclarations } from "./declarations";

describe("the playground's ambient declarations", () => {
  const printed = playgroundDeclarations(retailSchema);

  it("derives every table from the shipped schema module, keeping its description", () => {
    expect(printed).toContain('typeof import("./schema").retailDefinition');
    expect(printed).toContain('import("@minnowdb/kysely").InferKyselyDatabase<RetailSchema>');
    for (const table of retailSchema) {
      expect(printed).toContain(
        `  /** ${table.description} */\n  ${table.name}: RetailTables["${table.name}"];`,
      );
    }
  });

  it("declares the two names a snippet is handed", () => {
    expect(printed).toContain('declare const db: import("kysely").Kysely<DB>;');
    expect(printed).toContain(
      'declare const database: import("@minnowdb/core/client").MinnowDatabaseClient;',
    );
  });

  it("stays a script, so what it declares is global", () => {
    expect(printed).not.toMatch(/^\s*(import|export)\s/m);
  });

  it("shows the 1.0 setup this page runs: the stable database name and the declared schema", () => {
    expect(SETUP_SNIPPET).toContain(`database: "${PLAYGROUND_DATABASE}"`);
    expect(SETUP_SNIPPET).toContain("schema: retailDefinition");
    expect(SETUP_SNIPPET).toContain("await database.migrate(retailDefinition);");
    expect(SETUP_SNIPPET).not.toContain("incompatibleSchema");
  });
});
