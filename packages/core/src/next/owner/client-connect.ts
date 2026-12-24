/** Client-only native connector glue. Backend/worker/broker selection stays with the caller;
 * the public export map and defaults are a separate cutover step. */
import { ProtocolClient, type ProtocolClientOptions } from "./client.js";
import {
  OwnerConnector,
  relayPageLifecycle,
  type ConnectorOptions,
  type OwnerHandle,
} from "./connector.js";
import { MinnowDatabaseClient, type ClientLifecycle } from "./database-client.js";
import { ClientClosedError, OwnerUnreachableError } from "./errors.js";
import type { ClientStatus } from "./api.js";
export interface ClientConnectionOptions extends Omit<ConnectorOptions, "client"> {
  readonly protocolOptions?: ProtocolClientOptions;
  readonly onOwnerError?: ProtocolClient["onOwnerError"];
  /** Called whenever the derived `ClientStatus` transitions to a different value. */
  readonly onStatusChange?: (status: ClientStatus) => void;
  /** Explicit null suppresses page listeners (e.g. a host which relays them itself). */
  readonly lifecycleTarget?: Parameters<typeof relayPageLifecycle>[1] | null;
}

const clientStatusSubscribers = new WeakMap<
  MinnowDatabaseClient,
  (listener: (status: ClientStatus) => void) => () => void
>();

/**
 * Subscribes to derived `ClientStatus` transitions on a client created by `connectClient`.
 * Listeners are deduped (only called when the status changes) and errors thrown by one listener
 * are isolated from the connector and other listeners.
 */
export function subscribeClientStatus(
  client: MinnowDatabaseClient,
  listener: (status: ClientStatus) => void,
): () => void {
  const subscribe = clientStatusSubscribers.get(client);
  if (subscribe === undefined) throw new TypeError("Client was not created by connectClient");
  return subscribe(listener);
}

/** A single existing protocol/election state machine; never a second dispatcher or executor. */
export function connectClient(options: ClientConnectionOptions): MinnowDatabaseClient {
  const { protocolOptions, onOwnerError, onStatusChange, lifecycleTarget, ...input } = options;
  const settings = input.settings === undefined ? undefined : structuredClone(input.settings);
  const protocol = new ProtocolClient({
    ...protocolOptions,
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
      : (init) => {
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
            handle = originalStart(init);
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
  let connector: OwnerConnector;
  try {
    connector = new OwnerConnector({
      ...input,
      ...(settings === undefined ? {} : { settings }),
      client: protocol,
      startOwner,
    });
  } catch (error) {
    protocol.close();
    throw error;
  }
  let unlisten: () => void = () => undefined;
  const target =
    lifecycleTarget === undefined
      ? typeof window === "undefined"
        ? null
        : window
      : lifecycleTarget;
  try {
    if (target !== null) unlisten = relayPageLifecycle(connector, target);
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
    for (const listener of [...statusListeners]) {
      try {
        listener(next);
      } catch {
        // Isolate subscriber errors so one bad listener cannot break the client or other listeners.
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
    if (initialSuperseded !== null) throw initialSuperseded;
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
  const client = new MinnowDatabaseClient(protocol, lifecycle);
  clientStatusSubscribers.set(client, subscribeStatus);
  return client;
}
