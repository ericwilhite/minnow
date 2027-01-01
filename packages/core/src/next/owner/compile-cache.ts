/**
 * Fills the browser's compile cache with the engine's common code. A file of its own, which a split
 * owner worker (split-worker.ts) loads soon after its start. It runs in two places:
 *
 * 1. In the owner worker, `fillCompileCache` decides whether there is something to do. If so, it
 *    starts this same file as a second worker.
 * 2. In that second worker, `useEngine` uses the engine. It stores nothing.
 *
 * Chromium writes the cache of a file right after it has run, the second time it loads it, and
 * puts in what has been compiled by then: of the engine that is little, since a function is
 * compiled when it is first called. So the second worker opens a database that exists only in its
 * memory and runs the statements below, all before the browser gets to write. Every later visit
 * then finds these functions compiled.
 *
 * "Before the browser gets to write" means in microtasks: here nothing may wait for a timer, a
 * message or storage. So the second worker gets stand-ins for them. What still waits only misses
 * the cache; and a function that is not in it is compiled at its first call, as ever.
 *
 * The imports here are `import type`: a second worker must not load a file of the app.
 */
import type { OwnerHostStatus } from "./host.js";
import type { ClientMessage, OwnerMessage } from "./protocol.js";
import type { SplitEngine } from "./split-worker.js";
import type { SyncFile } from "../storage/contract.js";
import type { StoragePlatform } from "../storage/select.js";
import type { WebLockManager } from "../web-locks.js";

const NAME = "minnow-compile-cache";
/** The second worker needs about half a second. It may not go on forever. */
const LONGEST_FILL_MS = 20_000;

/** It starts once the owner has been idle for so many checks in a row. */
const IDLE_CHECKS = 2;
const IDLE_CHECK_MS = 100;
/**
 * A check that runs so much later was held up by other work. An idle device delays timers, too: by
 * a tenth on macOS, to save power.
 */
const BUSY_MS = 50;
/** An owner that is not idle within a minute goes without. */
const MOST_CHECKS = 600;
/** What the Vite plugin writes if the engine's file, and what it imports, has only Minnow's code. */
const ALONE = "minnow-engine:single";
/** Names the files whose work is done that a service worker answered for. An entry has no content. */
const DONE = "minnow-compile-cache";
/** More than the apps of one origin: each build adds one. */
const MOST_DONE = 8;

/**
 * Starts the second worker at the first visit with this build. An attempt that is cut short, as by
 * a closed tab, is not repeated: the browser then keeps what is compiled at the next visit.
 */
export async function fillCompileCache(engineFile: string, stopped: () => boolean): Promise<void> {
  // The second worker must not run code of the app: who cannot say so has no second worker.
  if (engineFile !== ALONE) return;
  const here = import.meta.url;
  if (!(await idle()) || stopped() || !(await isFirst(here)) || stopped()) return;
  const worker = new Worker(here, { type: "module", name: NAME });
  const end = () => {
    worker.terminate();
  };
  const longest = setTimeout(end, LONGEST_FILL_MS);
  worker.onmessage = () => {
    clearTimeout(longest);
    // The browser writes the cache just after that.
    setTimeout(end, 1_000);
  };
  worker.onerror = (event) => {
    // The page hears of the errors of the owner worker: this is none.
    event.preventDefault();
    clearTimeout(longest);
    end();
  };
}

/** Whether this is the first visit with the file `here`, whose name changes with the engine's. */
async function isFirst(here: string): Promise<boolean> {
  const request = lastRequest(here);
  if (request !== undefined && request.workerStart > 0) {
    // The browser keeps compiled code with the service worker's copy of a file, and does not tell
    // whether that copy is new. So this has to be remembered, next to those copies.
    const done = await caches.open(DONE);
    // No file has this address: a service worker that asks all caches must not find the entry.
    const mark = new URL(`/${DONE}/${encodeURIComponent(here)}`, here).href;
    if ((await done.match(mark)) !== undefined) return false;
    await done.put(mark, new Response());
    for (const old of (await done.keys()).slice(0, -MOST_DONE)) await done.delete(old);
    return true;
  }
  // The browser has just downloaded it. Later visits find it in the HTTP cache.
  if (!downloaded(request)) return false;
  // Downloaded again at once: this server lets nobody keep its files, so there is no cache to fill.
  await (await fetch(here)).text();
  return !downloaded(lastRequest(here));
}

/** Resolves once this worker has nothing to do; false if it always has. */
async function idle(): Promise<boolean> {
  let quiet = 0;
  for (let checks = 0; checks < MOST_CHECKS; checks++) {
    const before = performance.now();
    await new Promise((checked) => setTimeout(checked, IDLE_CHECK_MS));
    quiet = performance.now() - before < IDLE_CHECK_MS + BUSY_MS ? quiet + 1 : 0;
    if (quiet >= IDLE_CHECKS) return true;
  }
  return false;
}

const lastRequest = (url: string) =>
  performance.getEntriesByName(url).at(-1) as PerformanceResourceTiming | undefined;

/** Whether a request was answered over the network, not out of the HTTP cache. */
const downloaded = (request: PerformanceResourceTiming | undefined) =>
  request !== undefined && request.transferSize > request.encodedBodySize;

/** Marks a step as a live query. */
const LIVE = "LIVE ";
type Step = readonly [sql: string, params?: ReadonlyArray<string | number | null>];

/**
 * What most apps do, on tables of this module's own. It decides only what is compiled in advance:
 * no feature has to be here, and none works differently for it.
 */
const FIRST_OPEN: readonly Step[] = [
  [
    "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, mail TEXT UNIQUE, age INTEGER, admin BOOLEAN DEFAULT FALSE)",
  ],
  [
    "CREATE TABLE notes (id INTEGER PRIMARY KEY, user_id INTEGER REFERENCES users (id) ON DELETE CASCADE, title TEXT, stars INTEGER, score DOUBLE PRECISION, price NUMERIC(12,2), done BOOLEAN, info JSON, made TIMESTAMP, day DATE)",
  ],
  ["CREATE INDEX notes_user ON notes (user_id, made)"],
  ["CREATE INDEX notes_title ON notes (title)"],
  [
    "INSERT INTO users VALUES (1, 'Ada', 'ada@example.com', 36, TRUE), (2, 'Alan', 'alan@example.com', 41, FALSE), (3, 'Grace', NULL, NULL, FALSE)",
  ],
  [
    "INSERT INTO notes SELECT i, i % 3 + 1, 'note ' || (i % 7), i % 5, i * 1.5, i * 0.25, i % 2 = 0, '{\"kind\":\"idea\",\"rank\":1}', TIMESTAMP '2025-01-01' + i * INTERVAL '7 hours', DATE '2025-01-01' FROM generate_series(1, 150) AS g(i)",
  ],
  ["INSERT INTO notes (id, user_id, title) VALUES (1001, NULL, NULL)"],
];
const READS: readonly Step[] = [
  [`${LIVE}SELECT id, title FROM notes WHERE user_id = $1 ORDER BY made DESC, id LIMIT 20`, [2]],
  ["SELECT * FROM notes WHERE id = $1", [7]],
  ["SELECT id, title FROM notes WHERE id IN (3, 5, 900) ORDER BY id"],
  ["SELECT id, title, made FROM notes WHERE user_id = $1 ORDER BY made DESC LIMIT 50", [2]],
  [
    "SELECT * FROM notes WHERE title = $1 AND done = FALSE ORDER BY id LIMIT 20 OFFSET 5",
    ["note 3"],
  ],
  [
    "SELECT id, title FROM notes WHERE title LIKE 'note%' AND stars >= 2 ORDER BY score DESC, id LIMIT 10",
  ],
  ["SELECT id FROM notes WHERE LOWER(title) = 'note 1' OR title IS NULL ORDER BY title, id"],
  ["SELECT COUNT(*) AS n FROM notes"],
  ["SELECT COUNT(*) AS n, MIN(made) AS first, MAX(made) AS last FROM notes WHERE NOT done"],
  [
    "SELECT title, COUNT(*) AS n, SUM(score) AS total, AVG(score) AS mean, SUM(price) AS paid FROM notes GROUP BY title ORDER BY total DESC LIMIT 5",
  ],
  [
    "SELECT stars, done, COUNT(*) AS n, COUNT(DISTINCT user_id) AS people, SUM(CASE WHEN done THEN price ELSE 0 END) AS paid FROM notes WHERE made >= $1 GROUP BY stars, done HAVING COUNT(*) > 1 ORDER BY stars, done",
    ["2025-01-05"],
  ],
  [
    "SELECT DATE_TRUNC('month', made) AS month, COUNT(*) AS n, SUM(price * stars) AS total FROM notes GROUP BY 1 ORDER BY month",
  ],
  [
    "SELECT EXTRACT(YEAR FROM made) AS y, COUNT(*) AS n FROM notes WHERE day >= '2024-06-01' GROUP BY 1",
  ],
  ["SELECT DISTINCT title FROM notes WHERE title IS NOT NULL ORDER BY title"],
  [
    "SELECT n.id, n.title, u.name FROM notes n JOIN users u ON u.id = n.user_id WHERE u.admin = TRUE ORDER BY n.made DESC, n.id LIMIT 10",
  ],
  [
    "SELECT u.name, COUNT(n.id) AS n, SUM(n.price) AS paid FROM users u LEFT JOIN notes n ON n.user_id = u.id AND n.done GROUP BY u.name ORDER BY paid DESC, u.name",
  ],
  [
    "SELECT n.*, u.name FROM notes n LEFT JOIN users u ON u.id = n.user_id WHERE n.stars = 3 ORDER BY n.id LIMIT 5",
  ],
  [
    "SELECT u.id, (SELECT COUNT(*) FROM notes n WHERE n.user_id = u.id AND n.stars > 1) AS n FROM users u WHERE EXISTS (SELECT 1 FROM notes n WHERE n.user_id = u.id) ORDER BY u.id",
  ],
  [
    "SELECT id FROM notes WHERE user_id IN (SELECT id FROM users WHERE age > 40) AND score > (SELECT AVG(score) FROM notes) ORDER BY id LIMIT 5",
  ],
  [
    "WITH best AS (SELECT user_id, MAX(score) AS top FROM notes GROUP BY user_id) SELECT u.name, b.top FROM best b JOIN users u ON u.id = b.user_id ORDER BY b.top DESC",
  ],
  [
    "SELECT id, title FROM notes WHERE id < 3 UNION ALL SELECT id, name FROM users ORDER BY id, title",
  ],
  [
    "SELECT info ->> 'kind' AS kind, COUNT(*) AS n FROM notes WHERE info ->> 'kind' = 'idea' GROUP BY 1",
  ],
  [
    "SELECT id, info, UPPER(title) AS t, COALESCE(stars, 0) + 1 AS s, ROUND(price, 1) AS p FROM notes WHERE id > 140 ORDER BY id",
  ],
];
const WRITES: readonly Step[] = [
  [
    "INSERT INTO notes (id, user_id, title, made) VALUES ($1, $2, $3, $4)",
    [2001, 1, "new", "2025-03-01T10:00:00Z"],
  ],
  ["INSERT INTO users (id, name, mail) VALUES (4, 'Edsger', 'e@example.com') RETURNING id, name"],
  [
    "INSERT INTO users (id, name) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET name = excluded.name",
    [4, "Edsger D."],
  ],
  ["UPDATE notes SET title = $1, done = TRUE WHERE id = $2 RETURNING *", ["changed", 2001]],
  ["UPDATE notes SET stars = stars + 1 WHERE user_id = 2 AND stars < 3"],
  ["BEGIN"],
  ["INSERT INTO notes (id, user_id, title) VALUES (2002, 4, 'draft')"],
  ["SAVEPOINT a"],
  ["DELETE FROM notes WHERE id = $1", [2002]],
  ["ROLLBACK TO SAVEPOINT a"],
  ["SELECT COUNT(*) AS n FROM notes WHERE user_id = 4"],
  ["COMMIT"],
  ["DELETE FROM users WHERE id = 4"],
];

/** Resolves once every statement has run. */
export async function useEngine(engine: SplitEngine): Promise<void> {
  const platform = memoryPlatform();
  await use(engine, platform, FIRST_OPEN);
  // Again, from what the first one stored: an app opens a database far more often than it makes one.
  await use(engine, platform, [...READS, ...WRITES]);
}

/** Opens the database as a page does, runs `steps` one after the other and closes it. */
async function use(
  engine: SplitEngine,
  platform: MemoryPlatform,
  steps: readonly Step[],
): Promise<void> {
  let served: (status: OwnerHostStatus) => void = () => undefined;
  const ready = new Promise<void>((resolve, reject) => {
    served = (status) => {
      if (status.t === "minnow:ready") resolve();
      if (status.t === "minnow:failed") reject(new Error(status.error.message));
    };
  });
  const scope: Parameters<SplitEngine["installOwnerWorker"]>[0] = {
    onmessage: null,
    postMessage: (status) => {
      served(status);
    },
  };
  const { locks } = platform.navigator;
  const owner = engine.installOwnerWorker(
    scope,
    async (database, options) =>
      (await engine.chooseBackend(database, platform, undefined, options)).backend,
    {},
    { locks },
  );
  const { port1, port2 } = new MessageChannel();
  const page = new Page(port2);
  scope.onmessage?.({
    data: {
      t: "minnow:host",
      database: "compile-cache",
      build: "",
      clientPort: port1,
      brokerPort: null,
      settings: {},
    },
  });
  await ready;
  await page.hello(engine.PROTOCOL_VERSION, crypto.randomUUID().replaceAll("-", ""));
  for (const [sql, params] of steps)
    if (sql.startsWith(LIVE)) await page.subscribe(sql.slice(LIVE.length), params);
    else await page.run(sql, params);
  await owner.close();
}

/** As much of a client as the statements need: client.ts is not part of the engine's file. */
class Page {
  #seq = 0;
  #heard: (message: OwnerMessage) => void = () => undefined;
  readonly #port: MessagePort;
  constructor(port: MessagePort) {
    this.#port = port;
    port.onmessage = ({ data }: MessageEvent<OwnerMessage>) => {
      this.#heard(data);
    };
  }
  #ask(message: ClientMessage, end: OwnerMessage["t"]): Promise<void> {
    return new Promise((resolve, reject) => {
      this.#heard = (answer) => {
        if (answer.t === end) resolve();
        else if (answer.t === "error") reject(new Error(answer.error.message));
      };
      this.#port.postMessage(message);
    });
  }
  #header() {
    const seq = ++this.#seq;
    return {
      seq,
      sentAtMs: Date.now(),
      resolvedThrough: 0,
      live: false,
      resendable: true,
      retry: false,
      generation: 1,
    };
  }
  hello(protocol: number, clientId: string): Promise<void> {
    return this.#ask(
      {
        t: "hello",
        databaseId: null,
        protocol,
        build: "",
        clientId,
        livenessLock: "compile-cache",
        previousOwnerId: null,
        generation: 1,
      },
      "welcome",
    );
  }
  subscribe(text: string, params: Step[1] = []): Promise<void> {
    return this.#ask({ t: "subscribe", ...this.#header(), text, params }, "done");
  }
  run(text: string, params: Step[1] = []): Promise<void> {
    return this.#ask(
      {
        t: "statement",
        ...this.#header(),
        session: 0,
        text,
        prepared: null,
        knownColumnsVersion: -1,
        params,
        result: { windowBytes: 1 << 22, frameRows: null, wantRows: true, buffered: true },
      },
      "done",
    );
  }
}

/**
 * What would run in a later task, such as the rest of work that yields, runs in a microtask from
 * now on. For a worker that does nothing else, before it loads the engine.
 */
export function replaceTasks(): void {
  const soon = (callback: (...args: unknown[]) => void, ms = 0, ...args: unknown[]): number => {
    // A longer one bounds what does not end, or tidies up later: neither is wanted here.
    if (ms <= 5)
      queueMicrotask(() => {
        callback(...args);
      });
    return 0;
  };
  const replace = (name: string, value: unknown) => {
    Object.defineProperty(globalThis, name, { value, configurable: true, writable: true });
  };
  replace("setTimeout", soon);
  replace("setInterval", () => 0);
  replace("clearTimeout", () => undefined);
  replace("clearInterval", () => undefined);
  replace("MessageChannel", MemoryChannel);
  // The owner tells other tabs of itself: this one is none of their business.
  replace("BroadcastChannel", undefined);
}

class MemoryPort {
  onmessage: ((event: { readonly data: unknown }) => void) | null = null;
  other: MemoryPort | null = null;
  postMessage(data: unknown): void {
    queueMicrotask(() => this.other?.onmessage?.({ data }));
  }
  start(): void {
    // Always delivers.
  }
  close(): void {
    this.other = null;
  }
}
class MemoryChannel {
  readonly port1 = new MemoryPort();
  readonly port2 = new MemoryPort();
  constructor() {
    this.port1.other = this.port2;
    this.port2.other = this.port1;
  }
}

type MemoryPlatform = StoragePlatform & {
  readonly navigator: { readonly locks: WebLockManager };
};
/** Web Locks and OPFS that only this worker sees. */
function memoryPlatform(): MemoryPlatform {
  const held = new Set<string>();
  const locks: WebLockManager = {
    request: async (name, _options, callback) => {
      held.add(name);
      try {
        await callback({ name });
      } finally {
        held.delete(name);
      }
    },
    query: () =>
      Promise.resolve({
        held: [...held].map((name) => ({ name, clientId: "", mode: "exclusive" })),
      }),
  };
  const root = new MemoryDirectory();
  return {
    navigator: { locks, storage: { getDirectory: () => Promise.resolve(root) } },
    FileSystemFileHandle: MemoryFile,
  };
}

const missing = () => new DOMException("No such entry", "NotFoundError");
class MemoryDirectory {
  readonly kind = "directory";
  readonly #entries = new Map<string, MemoryDirectory | MemoryFile>();
  async *keys(): AsyncIterableIterator<string> {
    for (const name of this.#entries.keys()) yield Promise.resolve(name);
  }
  #child<T extends MemoryDirectory | MemoryFile>(
    Kind: new () => T,
    name: string,
    create = false,
  ): Promise<T> {
    let entry = this.#entries.get(name);
    if (entry === undefined && create) this.#entries.set(name, (entry = new Kind()));
    return entry instanceof Kind ? Promise.resolve(entry) : Promise.reject(missing());
  }
  getDirectoryHandle(name: string, options?: { create?: boolean }): Promise<MemoryDirectory> {
    return this.#child(MemoryDirectory, name, options?.create);
  }
  getFileHandle(name: string, options?: { create?: boolean }): Promise<MemoryFile> {
    return this.#child(MemoryFile, name, options?.create);
  }
  removeEntry(name: string): Promise<void> {
    this.#entries.delete(name);
    return Promise.resolve();
  }
}
class MemoryFile {
  readonly kind = "file";
  #bytes = new Uint8Array(1 << 16);
  #size = 0;
  #resize(size: number): void {
    if (size > this.#bytes.length) {
      const more = new Uint8Array(Math.max(size, this.#bytes.length * 2));
      more.set(this.#bytes.subarray(0, this.#size));
      this.#bytes = more;
    }
    if (size < this.#size) this.#bytes.fill(0, size, this.#size);
    this.#size = size;
  }
  createSyncAccessHandle(): Promise<SyncFile> {
    return Promise.resolve({
      read: (buffer, { at }) => {
        const part = this.#bytes.subarray(at, Math.min(this.#size, at + buffer.length));
        buffer.set(part);
        return part.length;
      },
      write: (buffer, { at }) => {
        if (at + buffer.length > this.#size) this.#resize(at + buffer.length);
        this.#bytes.set(buffer, at);
        return buffer.length;
      },
      truncate: (size) => {
        this.#resize(size);
      },
      getSize: () => this.#size,
      flush: () => undefined,
      close: () => undefined,
    });
  }
}

// The second worker starts here, at the end of the file, where all of the above exists. An app's own
// worker does not, whatever its name is.
if ((globalThis as { name?: unknown }).name === NAME && location.href === import.meta.url) {
  replaceTasks();
  void import("./split-engine.js").then(useEngine).then(
    () => {
      postMessage(NAME);
    },
    (error: unknown) => {
      // Nobody needs to know but this file's test.
      postMessage(String(error));
    },
  );
}
