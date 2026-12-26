import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { describe, expect, it } from "vitest";

/**
 * The error handling page is the one place an app author looks up what an error means and whether
 * the write took effect. Prose is not tested, so an error class can ship with no row on that page
 * and nothing notices. This test reads the published runtime entries of `@minnowdb/core` (the
 * same `exports` map a bundler reads) and requires every exported `*Error` class to be named, in
 * backticks, on `engine/errors.mdx`.
 */
const root = new URL("../", import.meta.url);
const errorsPage = readFileSync(
  fileURLToPath(new URL("apps/site/content/docs/engine/errors.mdx", root)),
  "utf8",
);
const manifest = JSON.parse(
  readFileSync(fileURLToPath(new URL("packages/core/package.json", root)), "utf8"),
) as { exports: Record<string, string | { default?: string }> };

/** Every runtime subpath core publishes, `.` and `./client` first. */
const subpaths = Object.entries(manifest.exports)
  .filter(([, target]) => {
    const file = typeof target === "string" ? target : target.default;
    return file?.endsWith(".js") === true;
  })
  .map(([subpath]) => subpath)
  .sort((a, b) => Number(b === "./client") - Number(a === "./client"))
  .sort((a, b) => Number(b === ".") - Number(a === "."));

function specifier(subpath: string): string {
  return subpath === "." ? "@minnowdb/core" : `@minnowdb/core/${subpath.slice(2)}`;
}

/** Node loads the built files as they are; an `import()` here would transform each one first. */
const load = createRequire(import.meta.url);

function exportedErrorClasses(): Map<string, string[]> {
  const found = new Map<string, string[]>();
  for (const subpath of subpaths) {
    const entry = load(specifier(subpath)) as Record<string, unknown>;
    for (const [name, value] of Object.entries(entry)) {
      if (!name.endsWith("Error") || typeof value !== "function") continue;
      if (!(value.prototype instanceof Error)) continue;
      found.set(name, [...(found.get(name) ?? []), specifier(subpath)]);
    }
  }
  return found;
}

/** Backticked identifiers ending in `Error` that are not Minnow exports by design. */
const notExported = new Set([
  "TypeError",
  "RangeError",
  // The default `AbortSignal` reason a cancelled call rejects with.
  "AbortError",
]);

describe("engine/errors.mdx documents every exported error class", () => {
  it("reads both main entries and finds the classes it must check", () => {
    expect(subpaths.slice(0, 2)).toEqual([".", "./client"]);
    const classes = exportedErrorClasses();
    // A walk that found nothing would pass vacuously.
    for (const name of [
      "MinnowError",
      "RequestExpiredError",
      "WritePathFailedError",
      "SpaceFailedError",
      "DurableFormatError",
      "SnapshotVersionError",
    ]) {
      expect(classes.get(name), name).toEqual(
        expect.arrayContaining(["@minnowdb/core", "@minnowdb/core/client"]),
      );
    }
    expect(classes.size).toBeGreaterThan(60);
  });

  it("names each exported *Error class from @minnowdb/core and its subpaths", () => {
    const classes = exportedErrorClasses();
    const undocumented = [...classes.keys()]
      .filter((name) => !errorsPage.includes(`\`${name}\``))
      .map((name) => `${name} (${(classes.get(name) ?? []).join(", ")})`)
      .sort();
    expect(undocumented).toEqual([]);
  });

  it("names no error class that core does not export", () => {
    const classes = exportedErrorClasses();
    // Subclasses that arrive with their own class (and match their exported base) are allowed
    // only while they are named beside that base.
    const subclasses = new Map([
      ["UnsupportedCatalogError", "DurableFormatError"],
      ["UnsupportedEncodingError", "DurableFormatError"],
    ]);
    const named = new Set(
      [...errorsPage.matchAll(/`([A-Z][A-Za-z]*Error)`/gu)].map((match) => match[1] ?? ""),
    );
    const unknown = [...named]
      .filter((name) => !classes.has(name) && !notExported.has(name))
      .filter((name) => {
        const base = subclasses.get(name);
        return base === undefined || !classes.has(base);
      })
      .sort();
    expect(unknown).toEqual([]);
  });
});
