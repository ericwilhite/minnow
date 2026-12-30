/**
 * Regression test for `scripts/api-contract.mts`: local `export { Foo };` statements without a
 * `moduleSpecifier` must preserve each symbol's real value/class/type mode rather than degrading
 * runtime classes and constants to type-only exports.
 */
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";
import { classifyDeclarationExports } from "./api-contract.mts";

describe("api-contract local export classification", () => {
  it("classifies local export { ... } declarations by their true runtime/type kind", () => {
    const dir = mkdtempSync(join(tmpdir(), "minnow-api-contract-"));
    try {
      const file = join(dir, "index.d.ts");
      writeFileSync(
        file,
        [
          "declare class Widget { id: number; }",
          "declare const VERSION: string;",
          "declare function createWidget(): Widget;",
          "interface WidgetOptions { name: string; }",
          "declare class TypeOnlyWidget { x: number; }",
          "export { Widget, VERSION, createWidget, WidgetOptions };",
          "export type { TypeOnlyWidget };",
          "",
        ].join("\n"),
      );
      expect(classifyDeclarationExports(file)).toEqual([
        { name: "createWidget", kind: "value" },
        { name: "TypeOnlyWidget", kind: "type" },
        { name: "VERSION", kind: "value" },
        { name: "Widget", kind: "type-and-value" },
        { name: "WidgetOptions", kind: "type" },
      ]);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
