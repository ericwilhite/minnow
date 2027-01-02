/* eslint-disable no-restricted-imports -- Node-only browser harness builds the app it serves. */
/**
 * An app set up as docs/engine/workers "Load the engine as its own file" says, built with Vite and
 * opened in a real browser: it answers and survives a missing, late or stalled engine file.
 */
import { mkdir, mkdtemp, readdir, readFile, realpath, rm, writeFile } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { extname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, test, type Page } from "@playwright/test";
import { build } from "vite";
import { minnow } from "../src/next/owner/entries/vite.js";

const WORKER = `
import { chooseBackend, installOwnerWorker } from "@minnowdb/core/worker/split";
installOwnerWorker(
  self,
  async (database, options) => (await chooseBackend(database, globalThis, undefined, options)).backend,
  {},
  { locks: navigator.locks },
);`;
const PAGE = `
import { classifyError, connectWorkerClient } from "@minnowdb/core/client";
const db = connectWorkerClient({
  database: "split",
  locks: navigator.locks,
  createOwnerWorker: () => new Worker(new URL("./worker.js", import.meta.url), { type: "module" }),
  openBroker: null,
  context: () => ({ kind: "page", visible: true, platform: { mobile: false }, superseded: false }),
  platform: { mobile: false },
});
globalThis.run = (sql) =>
  db.execute(sql).then(
    (result) => result.rows(),
    (error) => ({ name: error.name, retryable: classifyError(error).retryable }),
  );`;

const PAGES = ["index", "about"];

let directory: string;
let files: Map<string, Uint8Array>;
let server: Server;
let origin: string;
/** Answers a request for the engine's file: whether it is there, or only the first half of it. */
let engineIsThere: () => Promise<boolean> | boolean | "half";
let requested: string[];

test.beforeAll(async () => {
  // Bundlers know files by their real paths, and the temporary folder of macOS is a link.
  directory = await realpath(await mkdtemp(join(tmpdir(), "minnow-split-")));
  const core = fileURLToPath(new URL("../dist/next/owner/entries", import.meta.url));
  await mkdir(join(directory, "app"));
  await writeFile(join(directory, "app/worker.js"), WORKER);
  await writeFile(join(directory, "app/index.js"), PAGE);
  await writeFile(join(directory, "app/about.js"), "document.title = 'No database here';");
  for (const page of PAGES)
    await writeFile(
      join(directory, `app/${page}.html`),
      `<!doctype html><head></head><script type="module" src="/${page}.js"></script>`,
    );
  await build({
    root: join(directory, "app"),
    configFile: false,
    logLevel: "error",
    plugins: [minnow()],
    resolve: { alias: { "@minnowdb/core": core } },
    build: {
      outDir: join(directory, "site"),
      rollupOptions: { input: PAGES.map((page) => join(directory, `app/${page}.html`)) },
    },
  });
  files = new Map();
  for (const file of await readdir(join(directory, "site"), { recursive: true }))
    if (extname(file) !== "") files.set(`/${file}`, await readFile(join(directory, "site", file)));
  server = createServer((request, response) => {
    void (async () => {
      const path = request.url === "/" ? "/index.html" : (request.url ?? "");
      requested.push(path);
      const body = files.get(path.replace(/\?.*$/u, ""));
      const there = path.includes("split-engine") ? await engineIsThere() : true;
      if (body === undefined || there === false) {
        response.writeHead(404).end();
        return;
      }
      const type = path.includes(".js") ? "text/javascript" : "text/html";
      const cache = path.startsWith("/assets/") ? "max-age=31536000, immutable" : "no-cache";
      response.writeHead(200, { "content-type": type, "cache-control": cache });
      if (there === "half") response.write(body.subarray(0, body.length / 2));
      else response.end(body);
    })();
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  origin = `http://127.0.0.1:${String((server.address() as AddressInfo).port)}/`;
});
test.beforeEach(() => {
  requested = [];
  engineIsThere = () => true;
});
test.afterAll(async () => {
  server.closeAllConnections();
  server.close();
  await rm(directory, { recursive: true, force: true });
});

const run = (page: Page, sql: string) =>
  page.evaluate(
    (text) => (globalThis as unknown as { run(sql: string): Promise<unknown> }).run(text),
    sql,
  );

test("answers on the first visit and after a reload", async ({ page, browserName }) => {
  await page.goto(origin);
  await run(page, "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
  await run(page, "INSERT INTO t VALUES (1, 'a'), (2, 'b')");
  await page.reload();
  const sql =
    "SELECT v, ROW_NUMBER() OVER (ORDER BY id DESC) AS n FROM t WHERE v ~ '^[ab]$' ORDER BY id";
  expect(await run(page, sql)).toEqual([
    { v: "a", n: 2 },
    { v: "b", n: 1 },
  ]);
  const engines = requested.filter((path) => path.includes("split-engine"));
  if (browserName === "webkit") expect(engines.length).toBeGreaterThan(0);
  else expect(engines).toHaveLength(1);
});

test("lets only the pages that use the database fetch its files early", () => {
  const links = (page: string) =>
    (files.get(page)?.toString() ?? "").match(/<link rel="prefetch"/gu)?.length ?? 0;
  expect(PAGES.map((page) => links(`/${page}.html`))).toEqual([2, 0]);
});

test("waits for an engine file that comes late", async ({ page }) => {
  let come!: () => void;
  const late = new Promise<boolean>((resolve) => {
    come = () => {
      resolve(true);
    };
  });
  engineIsThere = () => late;
  await page.goto(origin);
  const answer = run(page, "SELECT 1 AS one");
  // Longer than a page waits for a worker that says nothing.
  await page.waitForTimeout(17_000);
  const workers = requested.filter((path) => path.includes("/worker-")).length;
  come();
  expect(await answer).toEqual([{ one: 1 }]);
  // It started no second worker meanwhile.
  expect(requested.filter((path) => path.includes("/worker-"))).toHaveLength(workers);
});

test("fails as retryable while the engine file is missing, and works once it is back", async ({
  page,
}) => {
  engineIsThere = () => false;
  await page.goto(origin);
  expect(await run(page, "SELECT 1 AS one")).toEqual({
    name: "OwnerUnreachableError",
    retryable: true,
  });
  engineIsThere = () => true;
  await expect.poll(() => run(page, "SELECT 1 AS one"), { timeout: 20_000 }).toEqual([{ one: 1 }]);
});

test("requests an engine file that stalls anew", async ({ page, browserName }) => {
  // The guide, "Slow networks": Firefox can hold the page's own request back behind the one that
  // stalls, so there a tab notices it only after about 2 minutes. As for a whole worker file in
  // upgrade-tabs-worker-file.spec.ts.
  const within = browserName === "firefox" ? 200_000 : 60_000;
  test.setTimeout(within + 30_000);
  let requests = 0;
  // A connection that broke: the rest never comes, and no error either.
  engineIsThere = () => requests++ > 0 || "half";
  await page.goto(origin);
  const started = Date.now();
  expect(await run(page, "SELECT 1 AS one")).toEqual([{ one: 1 }]);
  expect(Date.now() - started).toBeLessThan(within);
});
