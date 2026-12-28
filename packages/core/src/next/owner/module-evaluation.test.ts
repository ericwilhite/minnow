/**
 * What loading the engine may do before anything calls it. In a browser worker an error made while
 * the module's own body runs costs a second parse of the whole script (errors.ts `sharedError`),
 * which every page load pays. One constant is enough, so none is allowed.
 */
import { fileURLToPath } from "node:url";
import { createContext, runInContext } from "node:vm";
import { build } from "esbuild";
import { describe, expect, it } from "vitest";

/** Replaces every error class with one that records what it made, before the module runs. */
const RECORD_ERRORS = `
  globalThis.made = [];
  for (const name of ["Error","TypeError","RangeError","SyntaxError","ReferenceError","EvalError",
    "URIError","AggregateError","DOMException"]) {
    const note = (args) => made.push(name + ": " + String(args[0]));
    globalThis[name] = new Proxy(globalThis[name], {
      construct(target, args, type) { note(args); return Reflect.construct(target, args, type); },
      apply(target, self, args) { note(args); return Reflect.apply(target, self, args); },
    });
  }
`;

/** Runs `source` as a worker's script would run, and returns the errors its evaluation made. */
function errorsMadeBy(source: string): string[] {
  const context = createContext({
    DOMException,
    TextEncoder,
    TextDecoder,
    AbortController,
    AbortSignal,
    MessageChannel,
    performance,
    crypto,
    navigator: {},
    setTimeout,
    clearTimeout,
    queueMicrotask,
    structuredClone,
    console,
  });
  runInContext(RECORD_ERRORS, context);
  runInContext(source, context);
  return [...(runInContext("made", context) as string[])];
}

describe("engine module evaluation", () => {
  it.each([
    ["worker/auto", 1_000_000],
    ["worker/opfs", 1_000_000],
    ["worker/indexeddb", 1_000_000],
    ["worker/memory", 1_000_000],
    ["index", 1_000_000],
    ["client", 10_000],
    ["live", 1_000],
    ["broker", 1_000],
  ])("makes no error (%s)", async (entry, atLeast) => {
    const bundled = await build({
      entryPoints: [fileURLToPath(new URL(`./entries/${entry}.ts`, import.meta.url))],
      bundle: true,
      platform: "browser",
      format: "iife",
      globalName: "engine",
      write: false,
    });
    const source = bundled.outputFiles[0]?.text ?? "";
    expect(source.length).toBeGreaterThan(atLeast);
    expect(errorsMadeBy(source)).toEqual([]);
  });

  it("sees an error made by a constant, a subclass or a plain call", () => {
    expect(
      errorsMadeBy(
        'const a = new Error("a"); class B extends RangeError {} new B("b"); const c = Error("c"); const d = new DOMException("d");',
      ),
    ).toEqual(["Error: a", "RangeError: b", "Error: c", "DOMException: d"]);
  });
});
