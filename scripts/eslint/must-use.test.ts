/**
 * `minnow/must-use` (scripts/eslint/must-use.mjs) flags every form that discards a `@mustUse`
 * result, and none that uses it. Each line of the fixture ends `// flag` or `// ok`; the test
 * lints it with type information in an isolated project and compares the flagged lines.
 */
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { ESLint } from "eslint";
import tseslint from "typescript-eslint";
import { afterAll, expect, it } from "vitest";
import minnow from "./must-use.mjs";

const FIXTURE = `
declare class Store {
  /** @mustUse */
  append(n: number): number;
  /** @mustUse */
  appendAsync(n: number): Promise<number>;
  free(n: number): number;
}
declare const store: Store;
interface Charge {
  /** @mustUse */
  allocate(n: number): boolean;
}
declare class Pool implements Charge {
  allocate(n: number): boolean;
}
declare function checkCount(n: number): void;
declare const maybe: Store | undefined;
declare const other: Store;
declare const flag: boolean;
/** @mustUse */
declare function job(): Generator<void, number, void>;
export function* jobs(): Generator<void, number, void> {
  yield* job(); // flag
  yield; // ok
  const done = yield* job(); // ok
  return done; // ok
}
export async function cases(): Promise<number> {
  store.append(1); // flag
  void store.append(1); // flag
  maybe?.append(1); // flag
  [1, 2].forEach(() => maybe?.append(1)); // flag
  [1, 2].forEach(() => store.append(1)); // flag
  void (flag ? store.append(1) : other.append(1)); // flag
  flag && store.append(1); // flag
  await store.appendAsync(1); // flag
  store.appendAsync(1); // flag
  void Promise.resolve().then(() => store.append(1)); // flag
  (store.append(1) as number); // flag
  [1, 2].forEach(() => { return store.append(1); }); // flag
  void Promise.resolve().then(() => { return store.append(1); }); // flag
  void store.appendAsync(1).then(() => undefined); // flag
  void store.appendAsync(1).then((n) => n); // flag
  const x = (maybe?.append(1), 0); // flag
  new Pool().allocate(1); // flag
  void store.appendAsync(1).then(checkCount); // ok
  void store.appendAsync(1).then((n) => { if (n !== 1) throw new Error("short"); }); // ok
  const blocks = [1, 2].map(() => { return store.append(1); }); // ok
  store.free(1); // ok
  const kept = store.append(1); // ok
  if (store.append(1) !== 1) throw new Error("short"); // ok
  const taken = await store.appendAsync(1); // ok
  const counts = [1, 2].map(() => store.append(1)); // ok
  const later = Promise.resolve().then(() => store.append(1)); // ok
  return x + kept + taken + counts.length + blocks.length + (flag ? store.append(1) : 0) + (await later); // ok
}
`;

const dir = mkdtempSync(join(tmpdir(), "must-use-"));
afterAll(() => {
  rmSync(dir, { recursive: true, force: true });
});

it("flags each discarded @mustUse result and accepts each used one", async () => {
  writeFileSync(join(dir, "fixture.ts"), FIXTURE);
  writeFileSync(
    join(dir, "tsconfig.json"),
    JSON.stringify({
      compilerOptions: { strict: true, target: "es2022", lib: ["es2022"], noEmit: true },
      files: ["fixture.ts"],
    }),
  );
  const eslint = new ESLint({
    cwd: dir,
    overrideConfigFile: true,
    overrideConfig: [
      {
        files: ["**/*.ts"],
        languageOptions: {
          parser: tseslint.parser,
          parserOptions: { project: join(dir, "tsconfig.json"), tsconfigRootDir: dir },
        },
        // typescript-eslint's rule type is narrower than ESLint's plugin type; ESLint runs it as is.
        plugins: { minnow: minnow as unknown as ESLint.Plugin },
        rules: { "minnow/must-use": "error" },
      },
    ],
  });
  const [result] = await eslint.lintFiles(["fixture.ts"]);
  expect(result?.messages.filter((m) => m.ruleId !== "minnow/must-use")).toEqual([]);
  const flagged = [...new Set(result?.messages.map((m) => m.line))].sort((a, b) => a - b);
  const lines = FIXTURE.split("\n");
  const expected = lines.flatMap((line, i) => (line.endsWith("// flag") ? [i + 1] : []));
  expect(expected.length).toBe(18);
  expect(flagged.map((line) => lines[line - 1]?.trim())).toEqual(
    expected.map((line) => lines[line - 1]?.trim()),
  );
}, 60_000);
