/**
 * The selector over a real Vitest instance: a scratch project whose consumers read their inputs in
 * ways no import edge shows. Each must come out opaque, so any change selects it.
 */
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { afterAll, expect, it, vi } from "vitest";
import { createVitest } from "vitest/node";
import { selectTests, testNodes } from "./lib/affected-tests.mts";

const root = mkdtempSync(join(tmpdir(), "minnow-affected-graph-"));
afterAll(() => rmSync(root, { recursive: true, force: true }));

const files: Record<string, string> = {
  "fixture.txt": "original\n",
  "one.ts": "export const value = 1;\n",
  // Reads a file by a bare relative path.
  "bare-read.test.ts":
    'import { readFileSync } from "node:fs";\nimport { it } from "vitest";\n' +
    'it("reads", () => void readFileSync("fixture.txt", "utf8"));\n',
  // Imports a specifier built from strings.
  "computed.test.ts":
    'import { it } from "vitest";\nconst name = "one.ts";\n' +
    'it("imports", async () => void (await import("./" + name)));\n',
  // Loads built output whose source reads files.
  "packages/x/src/corpus.ts":
    'import { readdirSync } from "node:fs";\nexport const list = () => readdirSync("docs");\n',
  "packages/x/dist/corpus.js":
    'import { readdirSync } from "node:fs";\nexport const list = () => readdirSync("docs");\n',
  "dist-consumer.test.ts":
    'import { it } from "vitest";\nimport { list } from "./packages/x/dist/corpus.js";\n' +
    'it("lists", () => void list);\n',
  // Loads JSON through CommonJS require.
  "input.json": '{"value": 1}\n',
  "required.test.ts":
    'import { createRequire } from "node:module";\nimport { it } from "vitest";\n' +
    "const require = createRequire(import.meta.url);\n" +
    'it("requires", () => void require("./input.json"));\n',
  // Resolves a path through the ambient CommonJS require, with no node:module import.
  "resolved.test.ts":
    'import { it } from "vitest";\n' +
    'it("resolves", () => void require.resolve("./input.json"));\n',
  // Reads the run's PGlite snapshot, whose path MINNOW_PGLITE_SNAPSHOT may override.
  "scripts/pglite-snapshot.client.ts": "export const snapshot = () => null;\n",
  "snapshot.test.ts":
    'import { it } from "vitest";\nimport { snapshot } from "./scripts/pglite-snapshot.client.ts";\n' +
    'it("snapshot", () => void snapshot);\n',
  // Sees its input through an import edge only.
  "plain.test.ts":
    'import { it } from "vitest";\nimport { value } from "./one.ts";\nit("x", () => void value);\n',
};
for (const [file, text] of Object.entries(files)) {
  mkdirSync(dirname(join(root, file)), { recursive: true });
  writeFileSync(join(root, file), text);
}

it("selects consumers whose inputs no import edge shows", async () => {
  const vitest = await createVitest(
    "test",
    { root, config: false, watch: false, run: true, include: ["*.test.ts"] },
    {},
  );
  try {
    // This suite's own global setup names its snapshot; the baseline has no override.
    vi.stubEnv("MINNOW_PGLITE_SNAPSHOT", "");
    const nodes = await testNodes(vitest);
    const opaque = Object.fromEntries(nodes.map((n) => [n.file, n.opaque]));
    expect(opaque["bare-read.test.ts"]).toMatch(/reads files/u);
    expect(opaque["computed.test.ts"]).toMatch(/computed specifier/u);
    expect(opaque["dist-consumer.test.ts"]).toMatch(/packages\/x\/src\/corpus\.ts reads files/u);
    expect(opaque["required.test.ts"]).toMatch(/require/u);
    expect(opaque["resolved.test.ts"]).toMatch(/require/u);
    expect(opaque["plain.test.ts"]).toBeNull();
    expect(selectTests(nodes, ["docs/new.mdx"]).files).toEqual([
      "bare-read.test.ts",
      "computed.test.ts",
      "dist-consumer.test.ts",
      "required.test.ts",
      "resolved.test.ts",
    ]);
    expect(selectTests(nodes, ["one.ts"]).files).toContain("plain.test.ts");
    expect(opaque["snapshot.test.ts"]).toBeNull();
    // An explicit snapshot path can lead anywhere, through links too; `off` is no path.
    for (const [value, selected] of [
      ["fixtures/initdb.tar", true],
      ["off", false],
    ] as const) {
      vi.stubEnv("MINNOW_PGLITE_SNAPSHOT", value);
      const overridden = await testNodes(vitest);
      expect(selectTests(overridden, ["docs/new.mdx"]).files.includes("snapshot.test.ts")).toBe(
        selected,
      );
    }
  } finally {
    vi.unstubAllEnvs();
    await vitest.close();
  }
}, 60_000);
