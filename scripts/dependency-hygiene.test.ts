import { readFileSync } from "node:fs";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

const repoRoot = join(import.meta.dirname, "..");

function json(file: string): Record<string, unknown> {
  return JSON.parse(readFileSync(join(repoRoot, file), "utf8")) as Record<string, unknown>;
}

describe("dependency hygiene", () => {
  it("keeps Monaco's workspace sanitizer override installed", () => {
    const root = json("package.json") as {
      workspaces?: string[];
      devDependencies: Record<string, string>;
      overrides?: unknown;
    };
    const site = json("apps/site/package.json") as {
      dependencies: Record<string, string>;
    };
    const workspace = readFileSync(join(repoRoot, "pnpm-workspace.yaml"), "utf8");
    const lock = readFileSync(join(repoRoot, "pnpm-lock.yaml"), "utf8");

    expect(root.overrides).toBeUndefined();
    const workspacePackages = [...workspace.matchAll(/^\s*-\s*["']?([^"'\n]+)["']?\s*$/gm)].map(
      (m) => m[1],
    );
    expect(root.workspaces).toEqual(workspacePackages);
    expect(root.devDependencies["monaco-editor"]).toBe(site.dependencies["monaco-editor"]);
    const match = /"monaco-editor>dompurify":\s*"([^"]+)"/.exec(workspace);
    const patchedVersion = match?.[1];
    expect(patchedVersion).toBe("3.4.16");
    expect(lock).toContain(`dompurify@${patchedVersion}:`);
    expect(lock).not.toMatch(/dompurify@3\.(?:[0-3]\.|4\.(?:[0-9]|1[0-5])\b)/);
  });
});
