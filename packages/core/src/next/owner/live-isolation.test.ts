/** Page live helpers share native value contracts without importing native engine state. */
import { build } from "esbuild";
import { expect, it } from "vitest";

it("bundles page live decoding, reconciliation and diagnostics without native writers or governor", async () => {
  const result = await build({
    stdin: {
      sourcefile: "page-live-entry.ts",
      resolveDir: import.meta.dirname,
      contents: `
        export { decodeLiveColumn } from "./live-column.js";
        export { LiveRows } from "../live/rows.js";
        export { NativeLiveState } from "../live/state.js";
        export { prepareLiveError } from "../live/errors.js";
        export { MemoryAdmissionError } from "../memory-values.js";
      `,
    },
    bundle: true,
    platform: "browser",
    format: "esm",
    write: false,
    metafile: true,
  });
  const inputs = Object.keys(result.metafile.inputs);
  expect(inputs.some((name) => name.endsWith("/vector/column-codec.ts"))).toBe(true);
  expect(inputs.some((name) => name.endsWith("/memory-values.ts"))).toBe(true);
  expect(
    inputs.filter((name) => /\/next\/(?:exec|write|page|lower|storage|memory|spill)\//u.test(name)),
  ).toEqual([]);
  expect(
    inputs.filter((name) => /\/engine\/|\/owner\/(?:server|compose|host|native)\.ts$/u.test(name)),
  ).toEqual([]);
});

// The client and live entries decode values and frames but never open storage: they must not
// carry the durable registry (durable-format.ts), only its value slice (durable-value-format.ts).
// A top-level read of a registry export in any module they reach (format/log-frame.ts did, for
// its magics) keeps all of it, ~18 KB minified, and runs its native profile check at load.
it.each(["live", "client"])("the %s entry bundles without the durable registry", async (entry) => {
  const result = await build({
    entryPoints: [`${import.meta.dirname}/entries/${entry}.ts`],
    bundle: true,
    minify: true,
    platform: "browser",
    format: "esm",
    write: false,
    metafile: true,
  });
  const output = Object.values(result.metafile.outputs)[0]?.inputs ?? {};
  const shipped = Object.entries(output)
    .filter(([, { bytesInOutput }]) => bytesInOutput > 0)
    .map(([name]) => name);
  expect(shipped.filter((name) => name.endsWith("/next/durable-format.ts"))).toEqual([]);
  expect(shipped.some((name) => name.endsWith("/next/durable-value-format.ts"))).toBe(true);
});
