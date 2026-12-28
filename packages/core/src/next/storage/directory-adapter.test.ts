import { afterEach, expect, it, vi } from "vitest";
import { LegacyDataError, refuseLegacyOpfs } from "./legacy-data.js";

afterEach(() => {
  vi.unstubAllGlobals();
});

// Like a native handle, entries() brand-checks its receiver even through a Proxy.
class Directory {
  readonly #names = ["log"];
  readonly lookup = vi.fn();

  async *keys() {
    yield* this.#names;
  }

  async *entries() {
    for (const name of this.#names) yield [name, { kind: "file" }] as const;
  }

  async getFileHandle(name: string): Promise<unknown> {
    this.lookup(name);
    return {};
  }

  addLegacyFile(): void {
    this.#names.push("format.json");
  }
}

it("uses native file kinds but respects bound directory methods on a wrapper", async () => {
  vi.stubGlobal("FileSystemDirectoryHandle", Directory);
  const root = new Directory();
  await refuseLegacyOpfs(root, "db", ["log"]);
  expect(root.lookup).not.toHaveBeenCalled();

  const wrapped = new Proxy(root, {
    get(target, key) {
      if (key === "keys") return target.keys.bind(target);
      if (key === "getFileHandle") return target.getFileHandle.bind(target);
      return Reflect.get(target, key) as unknown;
    },
  });
  await refuseLegacyOpfs(wrapped, "db", ["log"]);
  expect(root.lookup).toHaveBeenCalledWith("log");
  root.addLegacyFile();
  await expect(refuseLegacyOpfs(wrapped, "db", ["log"])).rejects.toThrow(LegacyDataError);
});
