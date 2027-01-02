/**
 * The packed engine is ASCII only (strip-dist-comments.mjs): a browser then keeps the text of an
 * app's worker with one byte for each character. What the code says and does stays the same.
 */
import { join } from "node:path";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { build, transform } from "esbuild";
import { describe, expect, it } from "vitest";

const { stripComments } = (await import("./strip-dist-comments.mjs")) as {
  stripComments: (source: string) => string;
};
const core = fileURLToPath(new URL("../packages/core/src/next/owner/", import.meta.url));

describe("text outside ASCII in shipped files", () => {
  it("is spelled in ASCII and reads the same", async () => {
    const source = String.raw`
const n = 7;
const tag = (strings) => strings.raw.join("|");
export const values = [
  "…", "a … b", '"−" and \\ and ${"`"}', "\u2024", ${"`${n} … ${n + 1}`"}, ${"`…${`–${n}`}`"},
  ${"`no − span $\\{n} \\``"}, "汉字 😀", "\ud800", "plain", ${"tag`a…${n}\\u2026`"},
  { "ключ": "→" }, (({ "ключ": key }) => key)({ "ключ": 3 }), /…/u.test("…"), "\0…\n",
];`;
    const run = async (code: string) =>
      ((await import(`data:text/javascript,${encodeURIComponent(code)}`)) as { values: unknown[] })
        .values;
    const stripped = stripComments(source);
    expect(await run(stripped)).toEqual(await run(source));
    // Minifiers write characters where the code has escapes.
    const { code } = await transform(stripped, { minify: true, charset: "utf8", format: "esm" });
    expect(code.match(/[^\0-\x7f]+/gu)).toEqual(["…", "ключ", "ключ", "ключ", "…"]);
  });

  it("does not occur in the bundled engine", async () => {
    const { outputFiles } = await build({
      entryPoints: [join(core, "entries/worker/auto.ts"), join(core, "split-engine.ts")],
      bundle: true,
      minify: true,
      charset: "utf8",
      format: "esm",
      outdir: "out",
      write: false,
      plugins: [
        {
          name: "packed",
          setup({ onLoad }) {
            // esbuild knows no `u` flag.
            onLoad({ filter: new RegExp("[.]ts$") }, async ({ path }) => {
              const { code } = await transform(await readFile(path, "utf8"), { loader: "ts" });
              return { contents: stripComments(code), loader: "js" };
            });
          },
        },
      ],
    });
    expect(outputFiles).toHaveLength(2);
    for (const { text } of outputFiles) {
      expect(text.length).toBeGreaterThan(1_000_000);
      expect(text.match(/.{0,60}[^\0-\x7f].{0,60}/gu) ?? []).toEqual([]);
    }
  }, 120_000);
});
