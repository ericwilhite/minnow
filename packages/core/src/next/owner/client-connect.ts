/** Client connector wiring `MinnowDatabaseClient` to a custom owner transport and broker. */
import { reportListenerError } from "../report-error.js";
import { ProtocolClient, nextTask, type ProtocolClientOptions } from "./client.js";
import {
  OwnerConnector,
  markDeferredBrokerOwner,
  relayPageLifecycle,
  supportsDeferredBroker,
  type ConnectorOptions,
  type OwnerHandle,
} from "./connector.js";
import { MinnowDatabaseClient, type ClientLifecycle } from "./database-client.js";
import { ClientClosedError, OwnerUnreachableError } from "./errors.js";
import type { ClientStatus } from "./api.js";
import { sharedWorkerHarmful } from "./election.js";
import { PageReloads, type SupersededPage } from "./superseded-page.js";

export interface ClientConnectionOptions extends Omit<
  ConnectorOptions,
  "client" | "onSuperseded" | "reloads"
> {
  /**
   * The version of your app: a whole number that every deploy raises (a build number, or the time
   * of the build). Without it, 0.
   */
  readonly appVersion?: number;
  /**
   * The oldest `appVersion` whose tabs may use the database beside this one. Raise it with a change
   * that older code cannot work with, such as a renamed column: a tab below it is superseded
   * before this one connects (`whenSuperseded`).
   */
  readonly minAppVersion?: number;
  /**
   * What to do once a newer build of the app has the database and this one cannot use it any more.
   * `"reload"` (default) reloads the page once its address answers, never in a loop: at most four
   * times in the first minute, then at most once a minute, and ever less often if it gets the old
   * build each time.
   * `"prompt"` leaves that to you. Outside a page (a worker) nothing reloads.
   */
  readonly whenSuperseded?: "reload" | "prompt";
  /**
   * Called when that happens, and again whenever `reloading` changes. `reloading` says whether the
   * page reloads by itself; if not, ask the user to reload: every call fails with
   * `SupersededError` until then.
   */
  readonly onSuperseded?: (event: { readonly reloading: boolean }) => void;
  readonly protocolOptions?: Omit<
    ProtocolClientOptions,
    "protocol" | "minProtocol" | "capabilities" | "engine" | "appVersion" | "minAppVersion"
  >;
  readonly onOwnerError?: ProtocolClient["onOwnerError"];
  /** Called whenever the derived `ClientStatus` transitions to a different value. */
  readonly onStatusChange?: (status: ClientStatus) => void;
  /** Explicit null suppresses page listeners (e.g. a host which relays them itself). */
  readonly lifecycleTarget?: Parameters<typeof relayPageLifecycle>[1] | null;
}

/**
 * Connects a page to a database through your own `startOwner` and broker. For an owner in a Web
 * Worker, use `connectWorkerClient`.
 */
export function connectClient(options: ClientConnectionOptions): MinnowDatabaseClient {
  const {
    protocolOptions,
    onOwnerError,
    onStatusChange,
    lifecycleTarget,
    appVersion,
    minAppVersion,
    whenSuperseded = "reload",
    onSuperseded,
    ...input
  } = options;
  const target =
    lifecycleTarget === undefined
      ? typeof window === "undefined"
        ? null
        : window
      : lifecycleTarget;
  const page: SupersededPage | null = target;
  const settings = input.settings === undefined ? undefined : structuredClone(input.settings);
  // The owner checks its settings; the page takes a usable limit from them.
  const limit = settings?.memoryLimitBytes;
  const protocol = new ProtocolClient({
    ...(Number.isSafeInteger(limit) && (limit as number) > 0
      ? { liveMemoryBytes: limit as number }
      : {}),
    ...protocolOptions,
    ...(appVersion === undefined ? {} : { appVersion }),
    ...(minAppVersion === undefined ? {} : { minAppVersion }),
    ...(input.build === undefined ? {} : { build: input.build }),
  });
  if (onOwnerError !== undefined) protocol.onOwnerError = onOwnerError;
  const lifetimes = new Set<Promise<void>>();
  let closed = false,
    failure: { reason: unknown } | null = null;
  // Host construction and awaits may reenter close; read current state at each boundary.
  const isClosed = () => closed;
  const recordFailure = (reason: unknown) => {
    failure ??= { reason };
  };
  const originalStart = input.startOwner;
  const startOwner: ConnectorOptions["startOwner"] =
    originalStart === null
      ? null
      : (init, fileHangs) => {
          if (isClosed()) throw new ClientClosedError();
          let resolve: () => void = () => undefined,
            reject: (reason: unknown) => void = () => undefined;
          // Install ownership BEFORE invoking user/host construction: it may reenter close().
          const retired = new Promise<void>((yes, no) => {
            resolve = yes;
            reject = no;
          });
          lifetimes.add(retired);
          retired.then(
            () => lifetimes.delete(retired),
            (reason: unknown) => {
              recordFailure(reason);
              lifetimes.delete(retired);
            },
          );
          let handle: OwnerHandle;
          try {
            handle = originalStart(init, fileHangs);
          } catch (error) {
            resolve();
            throw error;
          }
          handle.stopped.then(() => resolve(), reject);
          if (isClosed()) {
            const terminate = () => {
              try {
                handle.terminate();
              } catch (error) {
                recordFailure(error);
                reject(error);
              }
            };
            try {
              const stopping = handle.stepDown?.("closing");
              if (stopping)
                stopping.catch((reason: unknown) => {
                  recordFailure(reason);
                  terminate();
                });
              else terminate();
            } catch (error) {
              recordFailure(error);
              terminate();
            }
          }
          return handle;
        };
  if (startOwner !== null && supportsDeferredBroker(originalStart))
    markDeferredBrokerOwner(startOwner);
  const tellSuperseded = (reloading: boolean): void => {
    if (!reloading) protocol.endLives();
    try {
      onSuperseded?.({ reloading });
    } catch (error) {
      reportListenerError(error);
    }
  };
  let reloading = false;
  const reloads =
    page === null || whenSuperseded !== "reload"
      ? null
      : new PageReloads({
          page,
          database: input.database,
          locks: input.locks,
          client: protocol,
          released: () => connector.released,
          tell: tellSuperseded,
        });
  let connector: OwnerConnector;
  try {
    connector = new OwnerConnector({
      ...input,
      ...(settings === undefined ? {} : { settings }),
      openBroker: sharedWorkerHarmful() ? null : input.openBroker,
      client: protocol,
      startOwner,
      reloads: (error) => {
        reloading = reloads?.supersede(error) === true;
        return reloading;
      },
      onSuperseded: () => {
        tellSuperseded(reloading);
      },
    });
  } catch (error) {
    protocol.close();
    throw error;
  }
  let unlisten: () => void = () => undefined;
  try {
    if (target !== null)
      unlisten = relayPageLifecycle((event) => {
        connector.lifecycle(event);
        reloads?.lifecycle(event);
      }, target);
  } catch (error) {
    connector.close();
    throw error;
  }
  const status = (): ClientStatus => {
    if (closed || connector.status === "closed") return "closed";
    if (connector.status === "superseded") return "superseded";
    if (connector.status === "connected") return "ready";
    if (protocol.gaveUp) return "unresponsive";
    return protocol.ownerId === null ? "connecting" : "reconnecting";
  };
  const statusListeners = new Set<(status: ClientStatus) => void>();
  if (onStatusChange !== undefined) statusListeners.add(onStatusChange);
  let lastStatus: ClientStatus = status();
  const notifyStatus = () => {
    const next = status();
    if (next === lastStatus) return;
    lastStatus = next;
    reloads?.connected(next === "ready");
    for (const listener of [...statusListeners]) {
      try {
        listener(next);
      } catch (error) {
        reportListenerError(error);
      }
    }
  };
  const unsubState = connector.subscribeState(notifyStatus);
  const subscribeStatus = (listener: (status: ClientStatus) => void): (() => void) => {
    if (closed || connector.status === "closed") return () => undefined;
    statusListeners.add(listener);
    return () => {
      statusListeners.delete(listener);
    };
  };
  const supersededError = () => protocol.supersededError;
  const ready = async () => {
    if (isClosed()) throw new ClientClosedError();
    const initialSuperseded = supersededError();
    if (initialSuperseded !== null) {
      await nextTask();
      throw initialSuperseded;
    }
    if (connector.status !== "connected") await connector.start();
    if (isClosed()) throw new ClientClosedError();
    const afterSuperseded = supersededError();
    if (afterSuperseded !== null) throw afterSuperseded;
    if (connector.status !== "connected" || !protocol.connected)
      throw new OwnerUnreachableError("no compatible native owner connected");
  };
  const lifecycle: ClientLifecycle = {
    get ready() {
      return ready();
    },
    status,
    subscribeStatus,
    async close() {
      closed = true;
      notifyStatus();
      unsubState();
      unlisten();
      reloads?.close();
      connector.close();
      statusListeners.clear();
      // No later owner start is allowed. Pending construction reserved its token before
      // calling out, so even reentrant close cannot miss a late returned native handle.
      while (lifetimes.size) await Promise.allSettled([...lifetimes]);
      if (failure) throw failure.reason;
      const lost = await connector.released;
      if (lost !== null) throw lost;
    },
  };
  return new MinnowDatabaseClient(protocol, lifecycle);
}
