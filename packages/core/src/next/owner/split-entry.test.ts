/** `@minnowdb/core/worker/split` as bundlers build it, and the Vite plugin that goes with it. */
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { build as viteBuild, type Plugin, type UserConfig } from "vite";
import { afterAll, describe, expect, it } from "vitest";
import * as auto from "./entries/worker/auto.js";
import { minnow } from "./entries/vite.js";
import * as split from "./entries/worker/split.js";

const directories: string[] = [];
afterAll(async () => {
  for (const directory of directories) await rm(directory, { recursive: true, force: true });
});
const entry = fileURLToPath(new URL("./entries/worker/split.ts", import.meta.url));

describe("the split worker entry", () => {
  it("has all that worker/auto has", () => {
    const functions = (module: object) =>
      Object.entries(module).map(([name, value]) => `${name}: ${typeof value}`);
    expect(functions(split)).toEqual(expect.arrayContaining(functions(auto)));
  });

  it("is one small file and one with the whole engine, so ready() never leaves a part behind", async () => {
    const { metafile } = await build({
      stdin: {
        contents: `import { chooseBackend, installOwnerWorker } from ${JSON.stringify(entry)};
          installOwnerWorker(self, chooseBackend, {}, {});`,
        resolveDir: ".",
      },
      bundle: true,
      splitting: true,
      minify: true,
      outdir: "out",
      platform: "browser",
      format: "esm",
      write: false,
      metafile: true,
    });
    const outputs = Object.entries(metafile.outputs).sort(([, a], [, b]) => b.bytes - a.bytes);
    const [[engine, { imports: engineImports }] = ["", { imports: [] }], ...small] = outputs;
    const imports = (file: string, kind: string) =>
      metafile.outputs[file]?.imports.filter((one) => one.kind === kind).map(({ path }) => path) ??
      [];
    // Later come the engine and what only fills the browser's compile cache.
    const later = imports("out/stdin.js", "dynamic-import");
    expect(later).toHaveLength(2);
    expect(later).toContain(engine);
    const cache = later.find((file) => file !== engine) ?? "";
    expect(metafile.outputs[cache]?.imports).toEqual([{ path: engine, kind: "dynamic-import" }]);
    // What the engine imports is there by then.
    expect(engineImports.every(({ kind }) => kind === "import-statement")).toBe(true);
    expect(imports("out/stdin.js", "import-statement")).toEqual(
      expect.arrayContaining(engineImports.map(({ path }) => path)),
    );
    // With what esbuild shares with the engine: the error classes that this entry exports.
    expect(small.reduce((sum, [, { bytes }]) => sum + bytes, 0)).toBeLessThan(16_000);
  });
});

describe("the Vite plugin", () => {
  interface Options {
    readonly page?: string;
    /** The code of the page. */
    readonly main?: string;
    /** The app's own `worker` settings. */
    readonly worker?: UserConfig["worker"];
  }
  const START =
    "new Worker(new URL('./worker.js', import.meta.url), { type: 'module' }).onmessage = console.log;";
  /** Builds a page with a worker, whose engine stands in for the real one by its module's name. */
  async function site(
    base: string,
    { page = "index.html", main = START, worker = {} }: Options = {},
  ): Promise<{ html: string; files: string[]; code: (file: string) => Promise<string> }> {
    const directory = await mkdtemp(join(tmpdir(), "minnow-vite-"));
    directories.push(directory);
    // An app's folder may have the name of a file that the plugin looks for.
    const root = join(directory, "split-engine");
    const engine = join(root, "core/next/owner");
    await mkdir(engine, { recursive: true });
    await mkdir(join(root, page, ".."), { recursive: true });
    await writeFile(join(engine, "shared.js"), "export const shared = () => performance.now();");
    await writeFile(
      join(engine, "split-engine.js"),
      "import { shared } from './shared.js'; export const engine = ['the engine', shared()];",
    );
    await writeFile(join(engine, "compile-cache.js"), "export const fill = console.log;");
    await writeFile(join(root, "telemetry.js"), "export const sent = fetch('/telemetry');");
    const loadsEngine = `void import('./core/next/owner/split-engine.js').then((m) => self.postMessage(m.engine));
      void import('./core/next/owner/compile-cache.js').then((m) => m.fill('minnow-engine:shared'));`;
    await writeFile(join(root, "worker.js"), loadsEngine);
    await writeFile(
      join(root, "sharing-worker.js"),
      `import { shared } from './core/next/owner/shared.js'; self.postMessage(shared());${loadsEngine}`,
    );
    await writeFile(
      join(root, "telling-worker.js"),
      `import { sent } from './telemetry.js'; self.postMessage(sent);${loadsEngine}`,
    );
    await mkdir(join(root, "export"));
    await writeFile(join(root, "export/worker.js"), "self.postMessage('no database either');");
    await writeFile(join(root, "other-worker.js"), "self.postMessage('no database');");
    await writeFile(join(root, "database.js"), START);
    await writeFile(
      join(root, "main.js"),
      `new Worker(new URL('./other-worker.js', import.meta.url), { type: 'module' });${main}`,
    );
    await writeFile(
      join(root, page),
      '<!doctype html><head></head><script type="module" src="/main.js"></script>',
    );
    await viteBuild({
      root,
      base,
      configFile: false,
      logLevel: "silent",
      plugins: [minnow()],
      worker,
      build: { rollupOptions: { input: join(root, page) } },
    });
    const files = await readdir(join(root, "dist"), { recursive: true });
    const code = (file: string) => readFile(join(root, "dist", file), "utf8");
    return { html: await code(page), files, code };
  }
  const links = (html: string) =>
    [...html.matchAll(/<link rel="prefetch" as="script" crossorigin href="([^"]+)">/gu)].map(
      ([, href]) => href ?? "",
    );

  it("builds workers in several files and lets the page fetch those of the database", async () => {
    const { html, files } = await site("/");
    const hrefs = links(html);
    expect(hrefs.map((href) => basename(href).replace(/-.*/u, ""))).toEqual(["worker", "split"]);
    for (const href of hrefs) {
      expect(href).toMatch(/^\/assets\//u);
      expect(files).toContain(href.slice(1));
    }
  });

  it.each([
    ["/app/", "index.html", "/app/assets/"],
    ["./", "index.html", "assets/"],
    ["./", "deep/er/index.html", "../../assets/"],
  ])("links them relative to the base %s from %s", async (base, page, prefix) => {
    const hrefs = links((await site(base, { page })).html);
    expect(hrefs).toHaveLength(2);
    for (const href of hrefs) expect(href.startsWith(prefix), href).toBe(true);
  });

  it.each([
    ["starts its worker in a file it imports", "import './database.js';", 2],
    ["loads the database later, perhaps", "globalThis.open = () => import('./database.js');", 0],
    ["does not use the database", "", 0],
    [
      "starts a worker that shares code with the engine",
      START.replace("./worker.js", "./sharing-worker.js"),
      2,
    ],
    [
      "inlines the worker",
      "import W from './worker.js?worker&inline'; new W().onmessage = console.log;",
      0,
    ],
  ])("links them from a page that %s: %s", async (_page, main, count) => {
    expect(links((await site("/", { main })).html)).toHaveLength(count);
  });

  it("is a plugin to TypeScript, too", () => {
    const plugin: Plugin = minnow();
    expect(plugin.name).toBe("minnowdb");
  });

  it.each(["/", "./"])(
    "tells a worker of the database from another one with its name at the base %s",
    async (base) => {
      const worker: UserConfig["worker"] = {
        rollupOptions: {
          output: {
            entryFileNames: ({ facadeModuleId }) =>
              (facadeModuleId ?? "").includes("/worker.js")
                ? facadeModuleId?.includes("/export/") === true
                  ? "export/w.js"
                  : "db/w.js"
                : "[name].js",
          },
        },
      };
      const other = START.replace("./worker.js", "./export/worker.js");
      const later = "globalThis.open = () => import('./database.js');";
      expect(links((await site(base, { main: other + later, worker })).html)).toEqual([]);
      expect(links((await site(base, { worker })).html)).toHaveLength(2);
    },
  );

  const chunks = (rule: (id: string) => string | undefined): Options["worker"] => ({
    rollupOptions: { output: { manualChunks: rule } },
  });
  it("links what the worker's own file imports, too", async () => {
    const { html } = await site("/", {
      main: START.replace("./worker.js", "./telling-worker.js"),
      worker: chunks((id) => /telemetry/.exec(id)?.[0]),
    });
    const names = links(html).map(
      (href) => /^(?:split-engine|telemetry|telling-worker)(?=-)/u.exec(basename(href))?.[0],
    );
    expect(names.sort()).toEqual(["split-engine", "telemetry", "telling-worker"]);
  });

  it.each<[string, string, Options["worker"], string]>([
    ["has the engine in a file of its own", "worker", {}, "single"],
    [
      "shares code of ours with it",
      "sharing-worker",
      chunks((id) => /shared/.exec(id)?.[0]),
      "single",
    ],
    [
      "has a chunk rule that puts its own code there",
      "telling-worker",
      chunks((id) => (/telemetry|split-engine\.js/u.test(id) ? "both" : undefined)),
      "shared",
    ],
    [
      "has a chunk rule that lets the engine's file import its own code",
      "telling-worker",
      chunks((id) => (/telemetry|shared/u.test(id) ? "both" : undefined)),
      "shared",
    ],
  ])("says whether the engine is alone if a worker %s", async (_what, name, worker, said) => {
    const main = START.replace("./worker.js", `./${name}.js`);
    const { files, code } = await site("/", { main, worker });
    const file = files.find((one) => one.includes(`assets/${name}-`)) ?? "";
    expect(/minnow-engine:\w+/u.exec(await code(file))?.[0]).toBe(`minnow-engine:${said}`);
  });

  it.each([
    ["starts it", START, ["/workers/worker.js", "/parts/split-engine.js"]],
    // Its name ends in the name of the other one.
    ["starts another", "globalThis.open = () => import('./database.js');", []],
  ])("keeps the app's own worker settings, where the page %s", async (_page, main, expected) => {
    const seen: string[] = [];
    const { html, files } = await site("/", {
      main,
      worker: {
        format: "iife",
        plugins: () => [
          {
            name: "app",
            transform(_code: string, id: string) {
              seen.push(basename(id));
            },
          },
        ],
        rollupOptions: {
          output: { entryFileNames: "workers/[name].js", chunkFileNames: "parts/[name].js" },
        },
      },
    });
    expect(seen).toEqual(
      expect.arrayContaining(["worker.js", "other-worker.js", "split-engine.js"]),
    );
    expect(links(html)).toEqual(expected);
    expect(files).toEqual(expect.arrayContaining(["workers/worker.js", "parts/split-engine.js"]));
  });
});
