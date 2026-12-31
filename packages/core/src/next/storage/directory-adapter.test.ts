import { afterEach, expect, it, vi } from "vitest";
import { StoreCorruptionError } from "./contract.js";
import { LegacyDataError, scanOpfsEntries } from "./legacy-data.js";

afterEach(() => {
  vi.unstubAllGlobals();
});

// Like a native handle, entries() brand-checks its receiver even through a Proxy.
class Directory {
  readonly #entries: Array<{ name: string; kind: "file" | "directory" }> = [
    { name: "log", kind: "file" },
  ];
  readonly lookup = vi.fn();

  async *keys() {
    for (const entry of this.#entries) yield entry.name;
  }

  async *entries() {
    for (const entry of this.#entries) yield [entry.name, { kind: entry.kind }] as const;
  }

  async getFileHandle(name: string): Promise<unknown> {
    this.lookup(name);
    const entry = this.#entries.find((item) => item.name === name);
    if (entry?.kind === "directory") throw new DOMException("is directory", "TypeMismatchError");
    return {};
  }

  addLegacyFile(): void {
    this.#entries.push({ name: "format.json", kind: "file" });
  }

  addDirectory(name: string): void {
    this.#entries.push({ name, kind: "directory" });
  }
}

it("uses native file kinds but respects bound directory methods on a wrapper", async () => {
  vi.stubGlobal("FileSystemDirectoryHandle", Directory);
  const root = new Directory();
  expect(await scanOpfsEntries(root, "db", ["log", "data"])).toBeNull();
  expect(root.lookup).not.toHaveBeenCalled();

  const wrapped = new Proxy(root, {
    get(target, key) {
      if (key === "keys") return target.keys.bind(target);
      if (key === "getFileHandle") return target.getFileHandle.bind(target);
      return Reflect.get(target, key) as unknown;
    },
  });
  expect(await scanOpfsEntries(wrapped, "db", ["log", "data"])).toBeNull();
  expect(root.lookup).toHaveBeenCalledWith("log");

  const withDir = new Directory();
  withDir.addDirectory("data");
  expect(await scanOpfsEntries(withDir, "db", ["log", "data"])).toBeInstanceOf(
    StoreCorruptionError,
  );
  expect(withDir.lookup).not.toHaveBeenCalled();

  // Error precedence with multiple bad entries: legacy outranks unknown, unknown outranks
  // directory-as-native-file, and native-file directories follow `nativeFiles` order.
  const multiDir = new Directory();
  multiDir.addDirectory("data");
  multiDir.addDirectory("root-0");
  const dirErr = await scanOpfsEntries(multiDir, "db", ["root-0", "log", "data"]);
  expect(dirErr).toBeInstanceOf(StoreCorruptionError);
  expect(dirErr?.message).toContain('"root-0"');
  multiDir.addDirectory("stray");
  const strayErr = await scanOpfsEntries(multiDir, "db", ["root-0", "log", "data"]);
  expect(strayErr).toBeInstanceOf(StoreCorruptionError);
  expect(strayErr?.message).toContain('"stray"');
  multiDir.addLegacyFile();
  await expect(scanOpfsEntries(multiDir, "db", ["root-0", "log", "data"])).rejects.toThrow(
    LegacyDataError,
  );

  root.addLegacyFile();
  await expect(scanOpfsEntries(wrapped, "db", ["log", "data"])).rejects.toThrow(LegacyDataError);
});
