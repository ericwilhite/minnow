/**
 * One browser tab of the interaction-plan simulator over the 1.0 engine.
 *
 * The plan runner and its shadow model live in the Playwright test process; each connection the
 * plan names is a real tab holding a 1.0 `MinnowDatabaseClient` (`connectWorkerClient`) over the
 * published module worker and broker SharedWorker sharing one real IndexedDB or OPFS database.
 */
import { connectWorkerClient, type MinnowDatabaseClient, type Param } from "@minnowdb/core/client";
import { toWireError, type WireError } from "../src/next/owner/errors.js";

type StoreKind = "indexeddb" | "opfs";

interface TabExecuteResult {
  kind: string;
  rowCount?: number;
}

interface TabQueryResult {
  columns: string[];
  rows: Array<Record<string, unknown>>;
}

interface TabFailure extends WireError {
  failed: true;
}

interface TabError {
  source: "window-error" | "unhandled-rejection";
  error: WireError;
}

let client: MinnowDatabaseClient | undefined;
let activeOwnerWorker: Worker | undefined;
let crashed = false;
let descriptor: { kind: StoreKind; name: string } | undefined;
const pageErrors: TabError[] = [];

window.addEventListener("error", (event) =>
  pageErrors.push({
    source: "window-error",
    error: toWireError(event.error ?? new Error(event.message)),
  }),
);
window.addEventListener("unhandledrejection", (event) => {
  pageErrors.push({
    source: "unhandled-rejection",
    error: toWireError(event.reason),
  });
});

function numberPlaceholders(sql: string): string {
  let out = "";
  let n = 0;
  let quote: string | null = null;
  for (const ch of sql) {
    if (quote !== null) {
      if (ch === quote) quote = null;
      out += ch;
    } else if (ch === "'" || ch === '"') {
      quote = ch;
      out += ch;
    } else if (ch === "?") {
      out += `$${String(++n)}`;
    } else {
      out += ch;
    }
  }
  return out;
}

function spawnOwnerWorker(kind: StoreKind): Worker {
  const url = new URL("./published-worker.ts", import.meta.url);
  url.searchParams.set("store", kind);
  const worker = new Worker(url, { type: "module" });
  activeOwnerWorker = worker;
  return worker;
}

function openBrokerPort(name: string): MessagePort {
  return new SharedWorker(new URL("./published-broker.ts", import.meta.url), {
    type: "module",
    name: `minnow-interaction-broker-${name}`,
  }).port;
}

async function connect(): Promise<MinnowDatabaseClient> {
  if (descriptor === undefined) throw new Error("open() first");
  crashed = false;
  activeOwnerWorker = undefined;
  const { kind, name } = descriptor;
  client = connectWorkerClient({
    database: name,
    locks: navigator.locks,
    createOwnerWorker: () => spawnOwnerWorker(kind),
    openBroker: typeof SharedWorker === "function" ? () => openBrokerPort(name) : null,
    context: () => ({
      kind: "page",
      visible: document.visibilityState === "visible",
      platform: { mobile: false },
      superseded: false,
    }),
    platform: { mobile: false },
  });
  await client.ready();
  return client;
}

function failure(error: unknown): TabFailure {
  return { failed: true, ...toWireError(error) };
}

async function lifecycle(action: () => Promise<void>): Promise<TabFailure | undefined> {
  try {
    await action();
    return undefined;
  } catch (error) {
    return failure(error);
  }
}

const tab = {
  open(kind: StoreKind, name: string): Promise<TabFailure | undefined> {
    return lifecycle(async () => {
      descriptor = { kind, name };
      await connect();
    });
  },
  async execute(sql: string, params?: Param[]): Promise<TabExecuteResult | TabFailure> {
    if (client === undefined) throw new Error("open() first");
    try {
      const result = await client.execute(numberPlaceholders(sql), params ?? []);
      return {
        kind: result.command.toLowerCase(),
        ...(typeof result.affectedRows === "number" ? { rowCount: result.affectedRows } : {}),
      };
    } catch (error) {
      return failure(error);
    }
  },
  async query(sql: string, params?: Param[]): Promise<TabQueryResult | TabFailure> {
    if (client === undefined) throw new Error("open() first");
    try {
      const result = await client.query(numberPlaceholders(sql), params ?? []);
      return {
        columns: result.columns.map((column) => column.name),
        rows: result.rows(),
      };
    } catch (error) {
      return failure(error);
    }
  },
  reopen(): Promise<TabFailure | undefined> {
    return lifecycle(async () => {
      if (client !== undefined && !crashed) {
        await client.close();
      }
      await connect();
    });
  },
  hasOwnerWorker(): boolean {
    return activeOwnerWorker !== undefined;
  },
  terminateOwnerWorker(): boolean {
    if (activeOwnerWorker === undefined) return false;
    const worker = activeOwnerWorker;
    activeOwnerWorker = undefined;
    if (typeof worker.onerror === "function") {
      worker.onerror(new ErrorEvent("error", { message: "simulated worker crash" }));
    } else {
      worker.terminate();
    }
    return true;
  },
  /** Terminates the active owner worker (if hosted by this tab) mid-call. */
  async crash(): Promise<void> {
    await new Promise((resolve) => setTimeout(resolve, 2));
    tab.terminateOwnerWorker();
    crashed = true;
  },
  maintain(): Promise<TabFailure | undefined> {
    return lifecycle(async () => {
      if (client === undefined) throw new Error("open() first");
      await client.compact();
      const report = await client.checkIntegrity();
      if (!report.ok) {
        throw new Error(`integrity after maintenance: ${JSON.stringify(report)}`);
      }
    });
  },
  close(): Promise<TabFailure | undefined> {
    if (crashed) {
      client = undefined;
      return Promise.resolve(undefined);
    }
    return lifecycle(async () => {
      await client?.close();
      client = undefined;
    });
  },
  pageErrors(): TabError[] {
    return [...pageErrors];
  },
};

Object.assign(window, { simulatorTab: tab });
const ready = document.querySelector("#ready");
if (ready !== null) ready.textContent = "Interaction simulator tab ready";
