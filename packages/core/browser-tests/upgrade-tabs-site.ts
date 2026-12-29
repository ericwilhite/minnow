/* eslint-disable no-restricted-imports -- Node-only browser harness bundles the builds it serves. */
/**
 * The site of the upgrade suite: several builds of one app, each bundled with content-hashed
 * worker and broker files as a bundler makes them, on one origin that can deploy another build,
 * keep serving old files to a tab (a stale cache), or drop a build's files.
 */
import { createServer, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { basename } from "node:path";
import { fileURLToPath } from "node:url";
import { build, type Plugin } from "esbuild";
import type { Report } from "../browser/upgrade-tabs/page.js";

export interface Build {
  readonly id: string;
  readonly page: string;
  readonly worker: string;
  readonly broker: string;
  readonly files: ReadonlyMap<string, Uint8Array>;
}

const source = (name: string) =>
  fileURLToPath(new URL(`../browser/upgrade-tabs/${name}`, import.meta.url));

/** Rewrites numbers in one built module: a later release of this build. */
export interface Later {
  /** An esbuild filter (Go syntax, no flags) naming the module's file. */
  readonly module: string;
  readonly replace: ReadonlyArray<readonly [RegExp, string]>;
}

/** The newest engine among the open tabs runs the database. */
export const LATER_ENGINE: Later = {
  module: String.raw`owner/engine-version\.js$`,
  replace: [[/\bENGINE_VERSION\s*=\s*[\d_]+/u, "ENGINE_VERSION = 1_001_000"]],
};
/** No wire protocol in common with this build. */
export const OTHER_PROTOCOL: Later = {
  module: String.raw`owner/protocol\.js$`,
  replace: [
    [/\bPROTOCOL_VERSION\s*=\s*\d+/u, "PROTOCOL_VERSION = 1000"],
    [/\bMIN_PROTOCOL_VERSION\s*=\s*\d+/u, "MIN_PROTOCOL_VERSION = 1000"],
  ],
};

/** What a build of the app says of itself; every deploy raises `appVersion`. */
export interface AppVersion {
  readonly appVersion?: number;
  readonly minAppVersion?: number;
}

/** URLs that a build shares with another one, as files without a hash in their name do. */
export interface SharedUrls {
  readonly worker?: string;
  readonly broker?: string;
}

function laterRelease(edits: readonly Later[], used: Set<Later>): Plugin {
  return {
    name: "later-release",
    setup(bundler) {
      for (const edit of edits)
        bundler.onLoad({ filter: new RegExp(edit.module) }, async ({ path }) => {
          const { readFile } = await import("node:fs/promises");
          let contents = await readFile(path, "utf8");
          for (const [from, to] of edit.replace) {
            if (!from.test(contents)) throw new Error(`${path} no longer holds ${String(from)}`);
            contents = contents.replace(from, to);
          }
          used.add(edit);
          return { contents, loader: "js" };
        });
    },
  };
}

/** Bundles one build. Two ids give two sets of file URLs, even for the same code. */
export async function bundle(
  id: string,
  later: readonly Later[] = [],
  app: AppVersion = {},
  shared: SharedUrls = {},
): Promise<Build> {
  const used = new Set<Later>();
  const { files, add } = bundler(id, [laterRelease(later, used)]);
  const worker = await add("new-worker.ts", {}, shared.worker);
  const broker = await add("new-broker.ts", {}, shared.broker);
  const page = await add("new-page.ts", {
    BUILD: JSON.stringify(id),
    WORKER_URL: JSON.stringify(worker),
    BROKER_URL: JSON.stringify(broker),
    APP_VERSION: JSON.stringify(app),
  });
  if (used.size !== later.length) throw new Error(`${id}: an edit's module was never bundled`);
  return { id, page, worker, broker, files };
}

/** The same app on 0.20.1, the published package under an alias (root package.json). */
export async function bundleOld(id: string): Promise<Build> {
  const { files, add } = bundler(id, []);
  const worker = await add("old-worker.ts");
  const page = await add("old-page.ts", {
    BUILD: JSON.stringify(id),
    WORKER_URL: JSON.stringify(worker),
  });
  return { id, page, worker, broker: "", files };
}

function bundler(id: string, plugins: Plugin[]) {
  const files = new Map<string, Uint8Array>();
  const add = async (entry: string, define: Record<string, string> = {}, at?: string) => {
    const result = await build({
      entryPoints: [source(entry)],
      bundle: true,
      minify: true,
      format: "esm",
      target: "es2022",
      write: false,
      outdir: "/",
      entryNames: "[name]-[hash]",
      banner: { js: `/* ${id} */` },
      define,
      plugins,
    });
    const output = result.outputFiles[0];
    if (output === undefined) throw new Error(`esbuild wrote nothing for ${entry}`);
    const url = at ?? `/assets/${id}/${basename(output.path)}`;
    files.set(url, output.contents);
    return url;
  };
  return { files, add };
}

/** One slow answer: when it was asked for, and when it was sent in full or the browser hung up. */
export interface Download {
  /** `worker`, or `empty` for a page that fetches the file itself. */
  readonly by: string;
  readonly from: number;
  to?: number;
  whole?: boolean;
}

/**
 * How a file arrives over `ms`: evenly in twenty pieces, or the same in four bursts with nothing
 * between them. `stallsOnce`: the first answer sends half the file and then nothing any more.
 */
export interface Slow {
  readonly ms: number;
  readonly how?: "evenly" | "in bursts" | "stallsOnce";
}

const PIECES = 20;
const BURSTS = 4;

/** Sends `body` as `slow` says, unless the browser hangs up. */
function trickle(
  response: ServerResponse,
  by: string,
  body: Buffer,
  slow: Slow,
  first: boolean,
): Download {
  const download: Download = { by, from: Date.now() };
  const size = Math.ceil(body.length / PIECES);
  const { ms, how = "evenly" } = slow;
  const last = how === "stallsOnce" && first ? PIECES / 2 : PIECES;
  const timers = Array.from({ length: last }, (_, i) => {
    const part = (i + 1) / PIECES;
    return setTimeout(
      () => {
        response.write(body.subarray(i * size, (i + 1) * size));
        if (i === PIECES - 1) response.end();
      },
      ms * (how === "in bursts" ? Math.ceil(part * BURSTS) / BURSTS : part),
    );
  });
  response.on("close", () => {
    for (const timer of timers) clearTimeout(timer);
    download.to = Date.now();
    download.whole = response.writableFinished;
  });
  return download;
}

export class Site {
  readonly reports: Report[] = [];
  /** Tabs a stale cache keeps on one build. */
  readonly stale = new Map<string, Build>();
  /** Requests to `/unanswered` that arrived; they stay open until the site closes. */
  unanswered = 0;
  /** Tabs whose next load, and only that, comes from a stale cache. */
  readonly staleOnce = new Map<string, Build>();
  /** Files whose text is replaced, by URL. */
  readonly replaced = new Map<string, string>();
  /** The Content-Security-Policy of the pages, if any. */
  policy: string | null = null;
  /** The network is gone: pages and files get no answer. The test's own reports still arrive. */
  away = false;
  /** Files that arrive slowly, by URL. */
  readonly slow = new Map<string, Slow>();
  readonly downloads: Download[] = [];
  /** Files that answer 404. */
  readonly missing = new Set<string>();
  /** Files that a cache still holds as the first build with that URL had them. */
  readonly cached = new Set<string>();
  /** Files that a browser may keep, as the hashed files of a bundler usually are. */
  readonly cacheable = new Set<string>();
  /** Builds whose files a deploy removed. */
  readonly removed = new Set<Build>();
  /** The builds whose worker file was served, in order. */
  readonly workers: Build[] = [];
  readonly #server: Server;
  readonly #builds = new Set<Build>();
  #current: Build;

  private constructor(first: Build) {
    this.#current = first;
    this.#builds.add(first);
    this.#server = createServer((request, response) => {
      const url = new URL(request.url ?? "/", "http://site");
      if (url.pathname === "/report") {
        let body = "";
        request.on("data", (chunk: Buffer) => (body += chunk.toString()));
        request.on("end", () => {
          this.reports.push(JSON.parse(body) as Report);
          response.writeHead(204).end();
        });
        return;
      }
      if (this.away) {
        request.socket.destroy();
        return;
      }
      if (url.pathname === "/unanswered") {
        this.unanswered++;
        return;
      }
      if (url.pathname === "/") {
        const tab = url.searchParams.get("tab") ?? "";
        const served = this.serves(tab);
        this.staleOnce.delete(tab);
        response
          .writeHead(200, {
            "content-type": "text/html",
            "cache-control": "no-store",
            ...(this.policy === null ? {} : { "content-security-policy": this.policy }),
          })
          .end(`<!doctype html><script type="module" src="${served.page}"></script>`);
        return;
      }
      // Where builds share a URL, the server has the file of the newest one.
      const builds = [...this.#builds];
      if (!this.cached.has(url.pathname)) builds.reverse();
      for (const candidate of builds) {
        const file =
          this.removed.has(candidate) || this.missing.has(url.pathname)
            ? undefined
            : candidate.files.get(url.pathname);
        if (file === undefined) continue;
        const text = this.replaced.get(url.pathname);
        if (url.pathname === candidate.worker) this.workers.push(candidate);
        response.writeHead(200, {
          "content-type": "text/javascript",
          "cache-control": this.cacheable.has(url.pathname)
            ? "public, max-age=31536000, immutable"
            : "no-store",
        });
        const slow = this.slow.get(url.pathname);
        if (slow === undefined) response.end(text ?? file);
        else
          this.downloads.push(
            trickle(
              response,
              String(request.headers["sec-fetch-dest"]),
              Buffer.from(text ?? file),
              slow,
              this.downloads.length === 0,
            ),
          );
        return;
      }
      response.writeHead(404, { "cache-control": "no-store" }).end();
    });
  }

  static async start(first: Build): Promise<Site> {
    const site = new Site(first);
    await new Promise<void>((resolve) => site.#server.listen(0, "127.0.0.1", resolve));
    return site;
  }

  get origin(): string {
    return `http://127.0.0.1:${String((this.#server.address() as AddressInfo).port)}`;
  }

  /** The build that the next load of `tab` gets. */
  serves(tab: string): Build {
    return this.staleOnce.get(tab) ?? this.stale.get(tab) ?? this.#current;
  }

  deploy(next: Build): void {
    this.#builds.add(next);
    this.#current = next;
  }

  of(tab: string, kind: Report["kind"], buildId?: string): Report[] {
    return this.reports
      .filter(
        (report) =>
          report.tab === tab &&
          report.kind === kind &&
          (buildId === undefined || report.build === buildId),
      )
      .sort((a, b) => a.t - b.t);
  }

  close(): void {
    this.#server.closeAllConnections();
    this.#server.close();
  }
}
