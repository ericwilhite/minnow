/** Side-effect-free owner worker registration helper used by the `@minnowdb/core/worker/*` entries. */
import type { StorageBackend } from "../storage/contract.js";
import type {
  OwnerHost,
  OwnerHostDeps,
  OwnerHostInit,
  OwnerHostStatus,
  OwnerHostCommand,
} from "./host.js";
import { WORKER_STARTED } from "./election.js";
import { startNativeOwnerHost, type OwnerBootOptions } from "./native-boot.js";
import { ClientClosedError, toWireError } from "./errors.js";
export interface OwnerWorkerScope {
  onmessage: ((event: { readonly data: unknown }) => void) | null;
  postMessage(status: OwnerHostStatus): void;
}
function initialization(data: unknown): OwnerHostInit {
  if (typeof data !== "object" || data === null)
    throw new TypeError("Invalid native worker initialization");
  const input = data as Partial<OwnerHostInit>;
  const port = (value: unknown) =>
    typeof value === "object" &&
    value !== null &&
    "postMessage" in value &&
    typeof value.postMessage === "function" &&
    "close" in value &&
    typeof value.close === "function";
  const settings = (value: unknown) =>
    typeof value === "object" && value !== null && !Array.isArray(value);
  if (
    input.t !== "minnow:host" ||
    typeof input.database !== "string" ||
    typeof input.build !== "string" ||
    !port(input.clientPort) ||
    (input.brokerPort !== null && !port(input.brokerPort)) ||
    !settings(input.settings)
  )
    throw new TypeError("Invalid native worker initialization");
  return input as OwnerHostInit;
}
/**
 * The longest the worker keeps startup progress within one phase before posting it: a tenth of
 * the page's no-progress bound (`progressBoundMs` in the settings), at most a second.
 */
function progressPostMs(settings: Readonly<Record<string, unknown>>): number {
  const bound = settings.progressBoundMs;
  return typeof bound === "number" && bound > 0 ? Math.min(1_000, bound / 10) : 1_000;
}

export function installOwnerWorker(
  scope: OwnerWorkerScope,
  backendFor: (
    database: string,
    options?: { readonly indexeddb?: { readonly durability?: "strict" | "relaxed" } },
  ) => StorageBackend | Promise<StorageBackend>,
  options: Omit<OwnerBootOptions, "backend" | "signal">,
  deps: Omit<OwnerHostDeps, "post">,
) {
  let starting: Promise<OwnerHost> | null = null,
    closed = false,
    reported = false,
    closing: Promise<void> | null = null;
  let resolveReady: (host: OwnerHost) => void = () => undefined,
    rejectReady: (error: unknown) => void = () => undefined;
  const ready = new Promise<OwnerHost>((resolve, reject) => {
    resolveReady = resolve;
    rejectReady = reject;
  });
  ready.catch(() => undefined);
  const post = (status: OwnerHostStatus) => {
    if (status.t === "minnow:failed") reported = true;
    scope.postMessage(status);
  };
  const failure = (error: unknown) => {
    rejectReady(error);
    if (!reported) post({ t: "minnow:failed", error: toWireError(error) });
  };
  const previous = scope.onmessage;
  const handler = ({ data }: { readonly data: unknown }) => {
    if (closed) return;
    const message = data as Partial<OwnerHostInit | OwnerHostCommand> | null;
    if (message?.t === "minnow:host") {
      try {
        const init = initialization(data);
        if (starting !== null) {
          init.clientPort.close();
          init.brokerPort?.close();
          throw new TypeError("Native worker already initialized");
        }
        const posted = { phase: "", at: 0 };
        const postEvery = progressPostMs(init.settings);
        // The worker's script is running: the first startup progress the page can see.
        scope.postMessage({ t: "minnow:progress", phase: WORKER_STARTED });
        starting = startNativeOwnerHost(
          init,
          async (database, backendOptions) => {
            const backend =
              backendOptions === undefined
                ? await backendFor(database)
                : await backendFor(database, backendOptions);
            if (closed) throw new ClientClosedError();
            return backend;
          },
          options,
          {
            ...deps,
            post,
            // A new phase is posted at once; progress within one at most every `postEvery`, far
            // inside the page's no-progress bound (connector.ts `ConnectorStatus`).
            progress: (phase) => {
              const now = Date.now();
              if (phase === posted.phase && now - posted.at < postEvery) return;
              posted.phase = phase;
              posted.at = now;
              scope.postMessage({ t: "minnow:progress", phase });
            },
          },
        );
        starting.then(resolveReady, failure);
      } catch (error) {
        failure(error);
      }
      return;
    }
    if (starting === null) {
      failure(new TypeError("Initialize the native worker before sending commands"));
      return;
    }
    if (message?.t === "minnow:stepDown")
      void starting.then((host) => host.stop(message.reason ?? "closing", true)).catch(failure);
    else if (message?.t === "minnow:broker" && message.brokerPort !== undefined) {
      const nextBroker = message.brokerPort;
      void starting
        .then((host) => {
          if (host.attachBroker !== undefined) host.attachBroker(nextBroker);
          else nextBroker.close();
        })
        .catch(() => {
          nextBroker.close();
        });
    } else if (message?.t === "minnow:client" && message.clientPort !== undefined) {
      const nextClient = message.clientPort;
      void starting
        .then((host) => host.server.accept(nextClient))
        .catch(() => {
          nextClient.close();
        });
    } else if (message?.t === "minnow:lifecycle")
      void starting
        .then((host) => {
          if (message.event !== undefined && message.platform !== undefined)
            host.lifecycle(message.event, message.platform);
        })
        .catch(failure);
  };
  scope.onmessage = handler;
  return {
    ready,
    close: () =>
      (closing ??= (async () => {
        closed = true;
        rejectReady(new ClientClosedError());
        if (scope.onmessage === handler) scope.onmessage = previous;
        if (starting === null) {
          rejectReady(new ClientClosedError());
          return;
        }
        const host = await starting.catch(() => null);
        if (host !== null) await host.stop("closing", true);
      })()),
  };
}
