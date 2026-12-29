/**
 * Page API of the multi-tab lane (browser-tests/next-owner-multitab.spec.ts): opens the
 * real native engine through the internal 1.0 client entry (`connectWorkerClient`), with or
 * without the port broker, and times what each call waits for.
 */
import { connectWorkerClient } from "../../dist/next/owner/entries/client.js";
import type { ProtocolClientOptions } from "../../dist/next/owner/client.js";
import type { MinnowDatabaseClient } from "../../dist/next/owner/database-client.js";

type Store = "opfs" | "indexeddb";
interface State {
  db: MinnowDatabaseClient;
  hosted: number;
  stopped: string[];
  /** How long the last owner worker took to load its script; null before it started. */
  scriptMs: number | null;
}
let state: State | null = null;
const pending = new Map<string, Promise<Outcome>>();
const gates = new Map<string, () => void>();

export interface Outcome {
  readonly ok: boolean;
  readonly ms: number;
  readonly rows?: unknown[];
  readonly error?: string;
  readonly message?: string;
  readonly sqlState?: string;
  readonly effect?: string;
}

const current = (): State => {
  if (state === null) throw new Error("open() first");
  return state;
};

async function timed(run: () => Promise<{ rows?: unknown }>): Promise<Outcome> {
  const start = performance.now();
  try {
    const result = await run();
    const method = result.rows;
    const rows = typeof method === "function" ? (method as () => unknown).call(result) : method;
    return {
      ok: true,
      ms: Math.round(performance.now() - start),
      ...(Array.isArray(rows)
        ? {
            // BigInt does not cross page.evaluate: report it as text.
            rows: (rows.slice(0, 5) as Array<Record<string, unknown>>).map((row) =>
              Object.fromEntries(
                Object.entries(row).map(([key, value]) => [
                  key,
                  typeof value === "bigint" ? String(value) : value,
                ]),
              ),
            ),
          }
        : {}),
    };
  } catch (error) {
    return {
      ok: false,
      ms: Math.round(performance.now() - start),
      error: error instanceof Error ? error.name : "Error",
      message: (error instanceof Error ? error.message : String(error)).slice(0, 600),
      ...(typeof error === "object" && error !== null && "sqlState" in error
        ? { sqlState: String(error.sqlState) }
        : {}),
      ...(typeof error === "object" && error !== null && "effect" in error
        ? { effect: String(error.effect) }
        : {}),
    };
  }
}

/** The broker's script; a string names a build, whose script has a URL of its own. */
function brokerUrl(build: string | boolean): URL {
  const url = new URL("./multitab-broker-worker.ts", import.meta.url);
  if (typeof build === "string") url.searchParams.set("build", build);
  return url;
}

/** The median of `count` point reads, one after another (µs). */
export async function pointReads(count: number): Promise<number> {
  const taken: number[] = [];
  const { db } = current();
  for (let i = 0; i < count; i++) {
    const start = performance.now();
    await db.query("SELECT n FROM t WHERE id = 1");
    taken.push(performance.now() - start);
  }
  return Math.round((taken.sort((a, b) => a - b)[count >> 1] ?? 0) * 1_000);
}

export async function open(
  name: string,
  options: {
    store: Store;
    broker: boolean | string;
    settings?: Record<string, unknown>;
    /** The version of Minnow, page and worker (default: this build's). */
    engine?: number;
    /** The version of the app, which older ones may not share the database with. */
    appVersion?: number;
  },
): Promise<Outcome & { hosting: boolean }> {
  const s: State = {
    db: null as unknown as MinnowDatabaseClient,
    hosted: 0,
    stopped: [],
    scriptMs: null,
  };
  const { engine, appVersion } = options;
  const version: ProtocolClientOptions = engine === undefined ? {} : { engine };
  s.db = connectWorkerClient({
    database: name,
    locks: navigator.locks,
    openBroker: options.broker
      ? () =>
          new SharedWorker(brokerUrl(options.broker), {
            type: "module",
            name: "minnow-next-multitab-broker",
          }).port
      : null,
    context: () => ({
      kind: "page",
      visible: document.visibilityState === "visible",
      platform: { mobile: false },
      superseded: false,
    }),
    platform: { mobile: false },
    createOwnerWorker: () => {
      s.hosted++;
      const url = new URL("./multitab-worker.ts", import.meta.url);
      url.searchParams.set("store", options.store);
      const created = performance.now();
      s.scriptMs = null;
      const worker = new Worker(url, { type: "module" });
      worker.addEventListener("message", (event: MessageEvent) => {
        const data = event.data as { t?: string; reason?: string };
        // The first thing the owner says is that its script runs.
        s.scriptMs ??= Math.round(performance.now() - created);
        if (data.t === "minnow:stopped") s.stopped.push(data.reason ?? "?");
      });
      return worker;
    },
    settings: { memoryLimitBytes: 256 * 1024 * 1024, ...version, ...options.settings },
    protocolOptions: version,
    ...(appVersion === undefined ? {} : { appVersion, minAppVersion: appVersion }),
  });
  state = s;
  const outcome = await timed(async () => {
    await s.db.ready();
    return {};
  });
  return { ...outcome, hosting: s.hosted > 0 };
}

export function status() {
  const s = current();
  return { status: s.db.status, hosted: s.hosted, stopped: s.stopped, scriptMs: s.scriptMs };
}

export function query(sql: string, params: unknown[] = []): Promise<Outcome> {
  return timed(() => current().db.query(sql, params as never));
}

export function execute(sql: string, params: unknown[] = []): Promise<Outcome> {
  return timed(() => current().db.execute(sql, params as never));
}

/** The database as a later build stores it; no tab may have it open. Returns the roots changed. */
export async function storeNewerFormat(name: string, store: Store): Promise<number> {
  const url = new URL("./newer-format-worker.ts", import.meta.url);
  const worker = new Worker(url, { type: "module" });
  const answer = new Promise<{ raised?: number; error?: string }>((resolve) => {
    worker.onmessage = (event: MessageEvent<{ raised?: number; error?: string }>) =>
      resolve(event.data);
  });
  worker.postMessage({ name, store });
  const { raised, error } = await answer;
  worker.terminate();
  if (raised === undefined) throw new Error(error);
  return raised;
}

/** Starts a statement without waiting; `settle(key)` reads its outcome. */
export function send(key: string, sql: string, params: unknown[] = []): void {
  pending.set(
    key,
    timed(() => current().db.execute(sql, params as never)),
  );
}

export async function settle(key: string): Promise<Outcome> {
  const outcome = pending.get(key);
  if (outcome === undefined) throw new Error(`nothing sent as ${key}`);
  return outcome;
}

/** Whether `key` has settled yet, without waiting. */
export async function settled(key: string): Promise<boolean> {
  const outcome = pending.get(key);
  if (outcome === undefined) throw new Error(`nothing sent as ${key}`);
  return Promise.race([
    outcome.then(() => true),
    new Promise<boolean>((r) => setTimeout(() => r(false), 0)),
  ]);
}

/**
 * Opens a transaction, runs `statements` in it, then holds it open until `release(key)`.
 * `settle(key)` reports the whole transaction.
 */
export function holdTransaction(
  key: string,
  statements: string[],
  options: { readOnly?: boolean } = {},
): Promise<Outcome> {
  let began: () => void = () => undefined;
  const inside = new Promise<void>((resolve) => (began = resolve));
  const gate = new Promise<void>((resolve) => gates.set(key, resolve));
  const whole = timed(async () => {
    await current().db.transaction(
      async (tx) => {
        for (const sql of statements) await tx.execute(sql);
        began();
        await gate;
      },
      { readOnly: options.readOnly ?? false },
    );
    return {};
  });
  pending.set(key, whole);
  return Promise.race([inside.then(() => ({ ok: true, ms: 0 })), whole]);
}

export function release(key: string): void {
  gates.get(key)?.();
}

/** Compacts the database, then checks its integrity; `rows` holds the report. */
export function compactAndCheck(): Promise<Outcome> {
  return timed(async () => {
    await current().db.compact();
    const { ok, issues } = await current().db.checkIntegrity();
    return { rows: [{ ok, issues: JSON.stringify(issues) }] };
  });
}

let acknowledged = 0;
/** Commits `sale`s of one unit each, one transaction after another, until the page goes away. */
export function startSales(): void {
  void (async () => {
    for (let id = 1; ; id++) {
      await current().db.transaction(async (tx) => {
        await tx.execute("INSERT INTO sale VALUES ($1)", [id]);
        await tx.execute("UPDATE stock SET qty = qty - 1");
        await tx.execute("INSERT INTO line VALUES ($1, $1)", [id]);
      });
      acknowledged = id;
    }
  })();
}
/** The last sale whose commit was acknowledged. */
export const acknowledgedSales = (): number => acknowledged;

export async function close(): Promise<Outcome> {
  return timed(async () => {
    await current().db.close();
    return {};
  });
}

export async function wipe(name: string): Promise<void> {
  const root = await navigator.storage.getDirectory();
  for await (const [entry] of (root as unknown as { entries(): AsyncIterable<[string]> }).entries())
    if (entry.includes(name))
      await root.removeEntry(entry, { recursive: true }).catch(() => undefined);
}

/**
 * Records when this page's ports receive anything (owner replies, `alive`, the broker's messages),
 * so a test can read the longest silence a waiting client sees. A port is a MessagePort, or without
 * a broker a BroadcastChannel whose frames carry the message. Install before `open()`.
 */
const heard: Array<{ at: number; t: unknown }> = [];
export function recordPortMessages(): void {
  recordMessages(MessagePort.prototype, (data) => data);
  recordMessages(BroadcastChannel.prototype, (data) => (data as { message?: unknown }).message);
}

type Receiver = MessagePort | BroadcastChannel;
function recordMessages(prototype: Receiver, messageOf: (data: unknown) => unknown): void {
  const descriptor = Object.getOwnPropertyDescriptor(prototype, "onmessage");
  // Accessors taken off the prototype and called with an explicit receiver below.
  // eslint-disable-next-line @typescript-eslint/unbound-method
  const get = descriptor?.get as ((this: Receiver) => unknown) | undefined;
  // eslint-disable-next-line @typescript-eslint/unbound-method
  const set = descriptor?.set as ((this: Receiver, value: unknown) => void) | undefined;
  if (get === undefined || set === undefined) return;
  Object.defineProperty(prototype, "onmessage", {
    configurable: true,
    get(this: Receiver) {
      return get.call(this);
    },
    set(this: Receiver, handler: ((event: MessageEvent) => void) | null) {
      set.call(
        this,
        handler === null
          ? null
          : (event: MessageEvent) => {
              const message = messageOf(event.data) as { t?: unknown } | null | undefined;
              if (message !== undefined) heard.push({ at: performance.now(), t: message?.t });
              handler.call(this, event);
            },
      );
    },
  });
}

/** Forgets the messages recorded so far, so that `wakeMs` reads what comes after. */
export function forgetPortMessages(): void {
  heard.length = 0;
}

/**
 * How this page waited for a new owner. `wakeMs`: from the broker's `registered` (the owner serves)
 * to the port to that owner, which the broker sends when this page asks for it again; null if no
 * `registered` was heard before the port, so nothing woke the page. `unreachable`: the broker said
 * so first, that a new owner is starting, and the page waits on a timer rather than for the lock.
 */
export function wakeUp(): { wakeMs: number | null; unreachable: boolean } {
  const first = (t: string) => heard.find((message) => message.t === t)?.at ?? Infinity;
  const port = first("port");
  const registered = first("registered");
  return {
    wakeMs: registered < port && port !== Infinity ? Math.round(port - registered) : null,
    unreachable: first("unreachable") < port,
  };
}

/** Runs `sql` and reports its time and the longest gap between port messages meanwhile. */
export async function silenceDuring(
  sql: string,
): Promise<Outcome & { maxGapMs: number; startedAt: number; endedAt: number }> {
  const startedAt = Date.now();
  const start = performance.now();
  heard.length = 0;
  const outcome = await query(sql);
  const times = [
    start,
    ...heard.map((message) => message.at).filter((t) => t >= start),
    performance.now(),
  ];
  let maxGapMs = 0;
  for (let i = 1; i < times.length; i++)
    maxGapMs = Math.max(maxGapMs, (times[i] ?? 0) - (times[i - 1] ?? 0));
  return { ...outcome, maxGapMs: Math.round(maxGapMs), startedAt, endedAt: Date.now() };
}

/** One probe, in epoch milliseconds so another page can compare. `end` null: unsettled. */
export interface Probe {
  start: number;
  end: number | null;
  ok: boolean;
  error?: string;
}

/** Sends `sql` (its answer: `rows`) every `everyMs` until `stopProbes`. */
let probing: { stop: boolean; probes: Probe[]; inFlight: Promise<unknown> | null } | null = null;
export function startProbes(
  everyMs: number,
  sql = "SELECT 1 AS one",
  rows: readonly unknown[] = [{ one: 1 }],
): void {
  const state: NonNullable<typeof probing> = { stop: false, probes: [], inFlight: null };
  probing = state;
  void (async () => {
    while (!state.stop) {
      const probe: Probe = { start: Date.now(), end: null, ok: false };
      state.probes.push(probe);
      const running = query(sql);
      state.inFlight = running;
      const outcome = await running;
      probe.end = Date.now();
      probe.ok = outcome.ok && JSON.stringify(outcome.rows) === JSON.stringify(rows);
      if (!probe.ok)
        probe.error = outcome.ok ? JSON.stringify(outcome.rows) : (outcome.error ?? "error");
      await new Promise((resolve) => setTimeout(resolve, everyMs));
    }
  })();
}
/**
 * Stops probing and waits up to `deadlineMs` for the probe still in flight; one that has not
 * settled by then is returned unsettled (`end` null), never dropped.
 */
export async function stopProbes(deadlineMs: number): Promise<Probe[]> {
  const state = probing;
  if (state === null) throw new Error("startProbes was not called");
  state.stop = true;
  probing = null;
  if (state.inFlight !== null)
    await Promise.race([state.inFlight, new Promise((resolve) => setTimeout(resolve, deadlineMs))]);
  return state.probes.map((probe) => ({ ...probe }));
}

export function hangOwner(ms: number): void {
  const channel = new BroadcastChannel("minnow-multitab:hang");
  channel.postMessage({ ms });
  channel.close();
}

export async function locks() {
  return navigator.locks.query();
}

/** Live queries opened by `openLive`, in order. */
const lives: Array<ReturnType<MinnowDatabaseClient["liveQuery"]>> = [];
/** Opens `count` live queries on `sql` in one task: more than one request window at once. */
export function openLive(count: number, sql: string): void {
  for (let i = 0; i < count; i++) {
    const store = current().db.liveQuery(sql);
    store.subscribe(() => undefined);
    lives.push(store);
  }
}

/**
 * Waits up to `ms` until every live query's rows are `rows` (as JSON), and counts each status with
 * its error's message. A live query in another state counts by that state.
 */
export async function liveStates(rows: string, ms: number): Promise<Record<string, number>> {
  const deadline = performance.now() + ms;
  for (;;) {
    const states: Record<string, number> = {};
    for (const store of lives) {
      const snapshot = store.getSnapshot();
      const state =
        snapshot.status === "error"
          ? `error: ${String(snapshot.error)}`
          : JSON.stringify(snapshot.rows) === rows
            ? "current"
            : snapshot.status;
      states[state] = (states[state] ?? 0) + 1;
    }
    if (states.current === lives.length || performance.now() > deadline) return states;
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}
