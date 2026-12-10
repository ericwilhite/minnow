/**
 * Page API of the multi-tab lane (browser-tests/next-owner-multitab.spec.ts): opens the
 * real native engine through the internal 1.0 client entry (`connectNativeWorkerClient`), with or
 * without the port broker, and times what each call waits for.
 */
import { connectNativeWorkerClient } from "../../dist/next/owner/entries/client.js";
import type { MinnowDatabaseClient } from "../../dist/next/owner/database-client.js";

type Store = "opfs" | "indexeddb";
interface State {
  db: MinnowDatabaseClient;
  hosted: number;
  stopped: string[];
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
      message: (error instanceof Error ? error.message : String(error)).slice(0, 300),
      ...(typeof error === "object" && error !== null && "sqlState" in error
        ? { sqlState: String(error.sqlState) }
        : {}),
      ...(typeof error === "object" && error !== null && "effect" in error
        ? { effect: String(error.effect) }
        : {}),
    };
  }
}

export async function open(
  name: string,
  options: { store: Store; broker: boolean; settings?: Record<string, unknown> },
): Promise<Outcome & { hosting: boolean }> {
  const s: State = { db: null as unknown as MinnowDatabaseClient, hosted: 0, stopped: [] };
  s.db = connectNativeWorkerClient({
    database: name,
    locks: navigator.locks,
    openBroker: options.broker
      ? () =>
          new SharedWorker(new URL("./multitab-broker-worker.ts", import.meta.url), {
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
      const worker = new Worker(url, { type: "module" });
      worker.addEventListener("message", (event: MessageEvent) => {
        const data = event.data as { t?: string; reason?: string };
        if (data.t === "minnow:stopped") s.stopped.push(data.reason ?? "?");
      });
      return worker;
    },
    settings: { memoryLimitBytes: 256 * 1024 * 1024, ...options.settings },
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
  return { status: s.db.status, hosted: s.hosted, stopped: s.stopped };
}

export function query(sql: string, params: unknown[] = []): Promise<Outcome> {
  return timed(() => current().db.query(sql, params as never));
}

export function execute(sql: string, params: unknown[] = []): Promise<Outcome> {
  return timed(() => current().db.execute(sql, params as never));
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
 * Records when this page's MessagePorts receive anything (owner replies, `alive`), so a test can
 * read the longest silence a waiting client sees. Install before `open()`.
 */
const heard: number[] = [];
export function recordPortMessages(): void {
  const descriptor = Object.getOwnPropertyDescriptor(MessagePort.prototype, "onmessage");
  // Accessors taken off the prototype and called with an explicit receiver below.
  // eslint-disable-next-line @typescript-eslint/unbound-method
  const get = descriptor?.get as ((this: MessagePort) => unknown) | undefined;
  // eslint-disable-next-line @typescript-eslint/unbound-method
  const set = descriptor?.set as ((this: MessagePort, value: unknown) => void) | undefined;
  if (get === undefined || set === undefined) return;
  Object.defineProperty(MessagePort.prototype, "onmessage", {
    configurable: true,
    get(this: MessagePort) {
      return get.call(this);
    },
    set(this: MessagePort, handler: ((event: MessageEvent) => void) | null) {
      set.call(
        this,
        handler === null
          ? null
          : (event: MessageEvent) => {
              heard.push(performance.now());
              handler.call(this, event);
            },
      );
    },
  });
}

/** Runs `sql` and reports its time and the longest gap between port messages meanwhile. */
export async function silenceDuring(sql: string): Promise<Outcome & { maxGapMs: number }> {
  const start = performance.now();
  heard.length = 0;
  const outcome = await query(sql);
  const times = [start, ...heard.filter((t) => t >= start), performance.now()];
  let maxGapMs = 0;
  for (let i = 1; i < times.length; i++)
    maxGapMs = Math.max(maxGapMs, (times[i] ?? 0) - (times[i - 1] ?? 0));
  return { ...outcome, maxGapMs: Math.round(maxGapMs) };
}

/** Sends `SELECT 1` every `everyMs` until `stop()`; returns the slowest answer. */
let probing: { stop: boolean; worst: number; count: number } | null = null;
export function startProbes(everyMs: number): void {
  const state = { stop: false, worst: 0, count: 0 };
  probing = state;
  void (async () => {
    while (!state.stop) {
      const outcome = await query("SELECT 1");
      state.worst = Math.max(state.worst, outcome.ms);
      state.count++;
      await new Promise((resolve) => setTimeout(resolve, everyMs));
    }
  })();
}
export function stopProbes(): { worstMs: number; count: number } {
  const state = probing;
  if (state === null) return { worstMs: -1, count: 0 };
  state.stop = true;
  return { worstMs: state.worst, count: state.count };
}

export function hangOwner(ms: number): void {
  const channel = new BroadcastChannel("minnow-multitab:hang");
  channel.postMessage({ ms });
  channel.close();
}

export async function locks() {
  return navigator.locks.query();
}
