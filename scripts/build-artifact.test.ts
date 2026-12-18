import { mkdtempSync, mkdirSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it } from "vitest";
import { recordBuildArtifact, verifyBuildArtifact } from "./build-artifact.mts";

const dirs: string[] = [];

function makeTempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "minnow-build-artifact-"));
  dirs.push(dir);
  return dir;
}

afterEach(() => {
  for (let dir = dirs.pop(); dir !== undefined; dir = dirs.pop()) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe("build-artifact manifest", () => {
  it("records and verifies nested directories and single files", () => {
    const root = makeTempDir();
    mkdirSync(join(root, "packages/core/dist/sub"), { recursive: true });
    mkdirSync(join(root, "apps/site/public"), { recursive: true });
    writeFileSync(join(root, "packages/core/dist/index.js"), "export const x = 1;\n");
    writeFileSync(join(root, "packages/core/dist/sub/a.js"), "export const a = 2;\n");
    writeFileSync(join(root, "apps/site/public/playground-types.json"), "{}\n");

    const options = {
      root,
      manifestPath: "build.sha256",
      commitPath: "build.commit",
      commit: "abc123",
      targets: ["packages/core/dist", "apps/site/public/playground-types.json"],
    };

    expect(recordBuildArtifact(options)).toBe(3);
    expect(verifyBuildArtifact(options)).toBe(3);
  });

  it("refuses commit mismatch, modified content, missing file, and unexpected extra file", () => {
    const root = makeTempDir();
    mkdirSync(join(root, "dist"), { recursive: true });
    writeFileSync(join(root, "dist/a.js"), "a");
    writeFileSync(join(root, "dist/b.js"), "b");

    const options = {
      root,
      manifestPath: "build.sha256",
      commitPath: "build.commit",
      commit: "commit-1",
      targets: ["dist"],
    };
    recordBuildArtifact(options);

    expect(() => verifyBuildArtifact({ ...options, commit: "commit-2" })).toThrow(
      /from commit-1, not commit-2/u,
    );

    writeFileSync(join(root, "dist/a.js"), "tampered");
    expect(() => verifyBuildArtifact(options)).toThrow(/SHA-256 mismatch/u);
    writeFileSync(join(root, "dist/a.js"), "a");

    writeFileSync(join(root, "dist/extra.js"), "c");
    expect(() => verifyBuildArtifact(options)).toThrow(/Unexpected built file/u);
    rmSync(join(root, "dist/extra.js"));

    rmSync(join(root, "dist/b.js"));
    expect(() => verifyBuildArtifact(options)).toThrow(/listed in manifest is missing/u);
  });
});
