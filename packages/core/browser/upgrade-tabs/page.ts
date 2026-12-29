/**
 * One tab of the upgrade suite (browser-tests/upgrade-tabs.spec.ts), the same for every build of
 * MinnowDB: `driver` adapts one build's client. It reads all the time, writes numbered rows, and
 * reports each load, answer, acknowledged row, reload notice and error to the test's server by
 * beacon, so what a closed or reloaded page saw is kept.
 */
export interface TabConfig {
  /** A 0.20.1 page has no `memory`. */
  readonly store: "opfs" | "indexeddb" | "memory";
  readonly db: string;
  readonly work?: "idle" | "write" | "transaction";
  readonly transactionMs?: number;
  readonly whenSuperseded?: "reload" | "prompt";
  /** How a 1.0 page treats 0.x data of the same name: leave it, or delete it. */
  readonly legacy?: "keep" | "refuse" | "ask";
  /** Reports itself as a tab in the background: a headless browser has none. */
  readonly background?: boolean;
  /** Sends a last request as the page goes away, as analytics do; the server never answers it. */
  readonly lastRequest?: boolean;
}

export interface Report {
  readonly t: number;
  readonly tab: string;
  readonly load: string;
  readonly build: string;
  readonly kind:
    "load" | "start" | "open" | "answer" | "sent" | "ack" | "superseded" | "deleted" | "error";
  /** `start`: the file of the worker that the page starts now. */
  readonly url?: string;
  readonly ids?: readonly string[];
  readonly reloading?: boolean;
  readonly where?: string;
  readonly name?: string;
  readonly reason?: string;
  /** What a failed call says of its write: `"none"` means that nothing was stored. */
  readonly effect?: string;
  readonly message?: string;
  readonly ms?: number;
}

export type Emit = (kind: Report["kind"], detail?: Partial<Report>) => void;

export interface Driver {
  readonly build: string;
  open(config: TabConfig, emit: Emit): Promise<void>;
  read(): Promise<unknown>;
  insert(id: string): Promise<unknown>;
  /** Two rows in one transaction, with `pause` between them. */
  transaction(ids: readonly [string, string], pause: () => Promise<void>): Promise<unknown>;
  ids(): Promise<string[]>;
  /** A call that needs the owner, and no table. */
  ready?(): Promise<unknown>;
  /** Opens a live query, as a component that appears now does; what it throws or shows. */
  openLive?(): Promise<string>;
  /**
   * Imports a snapshot of the database over itself, which replaces it for every tab, this one too.
   * `reopen`: then goes on with a new client, as the snapshots guide says.
   */
  replace?(reopen: boolean): Promise<void>;
  close?(): Promise<void>;
}

export interface TabHandle {
  stop(): void;
  ids(): Promise<string[]>;
  ready(): Promise<void>;
  openLive(): Promise<string>;
  replace(reopen?: boolean): Promise<void>;
  /** Closes the client; the page stays open. */
  close(): Promise<void>;
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

export function failure(where: string, error: unknown): Partial<Report> {
  const { name, reason, effect, message } = error as {
    name?: string;
    reason?: string;
    effect?: string;
    message?: string;
  };
  return {
    where,
    name: name ?? "unknown",
    ...(reason === undefined ? {} : { reason }),
    ...(effect === undefined ? {} : { effect }),
    message: (message ?? String(error)).slice(0, 300),
  };
}

export function runTab(driver: Driver): void {
  const query = new URL(location.href).searchParams;
  const tab = query.get("tab") ?? "";
  const config = JSON.parse(query.get("config") ?? "{}") as TabConfig;
  const load = crypto.randomUUID().slice(0, 8);
  const emit: Emit = (kind, detail = {}) => {
    const t = performance.timeOrigin + performance.now();
    navigator.sendBeacon(
      "/report",
      JSON.stringify({ t, tab, load, build: driver.build, kind, ...detail }),
    );
  };
  let stopped = false;
  let sequence = 0;
  const nextId = () => `${tab}.${load}.${String(++sequence)}`;
  const attempt = async (ids: readonly string[], run: () => Promise<unknown>) => {
    emit("sent", { ids });
    try {
      await run();
      emit("ack", { ids });
    } catch (error) {
      emit("error", { ids, ...failure("write", error) });
      await sleep(100);
    }
  };
  const read = async () => {
    while (!stopped) {
      try {
        await driver.read();
        emit("answer");
      } catch (error) {
        emit("error", failure("read", error));
      }
      await sleep(50);
    }
  };
  const write = async () => {
    while (!stopped) {
      if (config.work === "transaction") {
        const ids = [nextId(), nextId()] as const;
        await attempt(ids, () =>
          driver.transaction(ids, () => sleep(config.transactionMs ?? 1_000)),
        );
      } else {
        const id = nextId();
        await attempt([id], () => driver.insert(id));
      }
      await sleep(10);
    }
  };
  const handle: TabHandle = {
    stop: () => {
      stopped = true;
    },
    ids: () => driver.ids(),
    ready: async () => {
      await driver.ready?.();
    },
    openLive: async () => (await driver.openLive?.()) ?? "not supported",
    replace: async (reopen = false) => {
      await driver.replace?.(reopen);
    },
    close: async () => {
      await driver.close?.();
    },
  };
  (globalThis as { minnowTab?: TabHandle }).minnowTab = handle;
  if (config.lastRequest === true)
    addEventListener("pagehide", () => navigator.sendBeacon("/unanswered", tab));
  if (config.background === true)
    Object.defineProperty(document, "visibilityState", { get: () => "hidden" });
  const open = async () => {
    while (!stopped) {
      try {
        await driver.open(config, emit);
        emit("open");
        break;
      } catch (error) {
        emit("error", failure("open", error));
        await sleep(250);
      }
    }
    void read();
    if (config.work === "write" || config.work === "transaction") void write();
  };
  emit("load");
  void open();
}
