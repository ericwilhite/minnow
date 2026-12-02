/**
 * The engine's statement holdings refuse a pin report by figure, in the built declarations a
 * strict TypeScript consumer compiles against (#71 r8 review P2: the access-layer `Statement`
 * still accepted `pinned` and `retainedInput`, so a consumer could install a figure the
 * concrete statement then dropped).
 *
 * Law (lead decision 2026-11-29, memory/README.md "Holder inventory"): an engine statement reports
 * its snapshots' pins by identity only (`StatementHoldings`); retained input is the portable
 * loader's own field. The compiler, not a runtime check, refuses the rest.
 *
 * Reads `packages/core/dist` (built by `npm run test:prepare`, `tsc -b`).
 */
// eslint-disable-next-line no-restricted-imports -- Test-only: compiles a consumer on disk.
import { existsSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
// eslint-disable-next-line no-restricted-imports -- Test-only: compiles a consumer on disk.
import { tmpdir } from "node:os";
// eslint-disable-next-line no-restricted-imports -- Test-only: compiles a consumer on disk.
import { join, resolve } from "node:path";
import ts from "typescript";
import { expect, it } from "vitest";

const DECLARATIONS = resolve(import.meta.dirname, "../../../dist/next/access/modify.d.ts");

it("the built Statement declarations refuse a figure and retained input in waitHoldings", () => {
  expect(
    existsSync(DECLARATIONS),
    `${DECLARATIONS} is missing: run npm run test:prepare first`,
  ).toBe(true);
  const dir = mkdtempSync(join(tmpdir(), "statement-holdings-"));
  const consumer = join(dir, "consumer.ts");
  writeFileSync(
    consumer,
    `import type { Statement } from ${JSON.stringify(DECLARATIONS.replace(/\.d\.ts$/u, ""))};
declare const statement: Statement;
// By identity: accepted.
statement.waitHoldings = () => ({ grants: [] });
// @ts-expect-error A figure cannot say that two statements keep one hold.
statement.waitHoldings = () => ({ grants: [], pinned: () => 8192 });
// @ts-expect-error Retained input is the portable loader's, never a statement's.
statement.waitHoldings = () => ({ grants: [], retainedInput: () => 8192 });
const holdings = statement.waitingHoldings?.();
// @ts-expect-error What a statement reports has no figure to read either.
holdings?.pinned?.();
`,
  );
  try {
    const program = ts.createProgram([consumer], {
      strict: true,
      noEmit: true,
      skipLibCheck: true,
      target: ts.ScriptTarget.ES2022,
      module: ts.ModuleKind.ESNext,
      moduleResolution: ts.ModuleResolutionKind.Bundler,
    });
    const diagnostics = ts
      .getPreEmitDiagnostics(program)
      .map((d) => `${String(d.code)}: ${ts.flattenDiagnosticMessageText(d.messageText, "\n")}`);
    // An unused @ts-expect-error (TS2578) would mean a figure was accepted.
    expect(diagnostics).toEqual([]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
