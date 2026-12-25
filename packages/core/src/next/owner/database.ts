/**
 * Local, no-broker facade over the real native owner. Published default switch is held.
 *
 * ## Full storage
 * An owner that storage refused space answers reads and refuses writes until it is closed and
 * opened again (`Owner.onReopenDue`). This facade does that itself, on the same client: requests
 * made meanwhile wait and go to the new owner. If the disk is too full even to open, requests fail
 * with `StoreQuotaError` and the open is tried again every `fullStorageTiming.restartMs`; those
 * made during a try wait for it.
 */
import { StoreQuotaError, quotaRefusal } from "../storage-errors.js";
import { MinnowDatabaseClient } from "./database-client.js";
import type { ClientStatus } from "./api.js";
import { ProtocolClient } from "./client.js";
import { ClientClosedError, DatabaseReplacedError, OwnerUnreachableError } from "./errors.js";
import { createLocalChannel } from "./local-port.js";
import { fullStorageTiming } from "./full-storage-timing.js";
import { openOwner, type Owner, type OwnerBootOptions } from "./native-boot.js";
export class MinnowDatabase extends MinnowDatabaseClient {
  static async open(input: OwnerBootOptions): Promise<MinnowDatabase> {
    const options = { ...input };
    let owner = await openOwner(options);
    let activeChannel = createLocalChannel();
    const client = new ProtocolClient();
    const statusListeners = new Set<(status: ClientStatus) => void>();
    let currentStatus: ClientStatus = "ready";
    let closed = false;
    let replaced: DatabaseReplacedError | null = null;
    let reconnecting: Promise<void> | null = null;
    let stopMessage = "The local native owner stopped";
    /** The refusal that keeps the store from opening again, while it does. */
    let storageFull: StoreQuotaError | null = null;
    let reopening: Promise<void> | null = null;
    /** The owner a reopen closes: its step-down is expected, however late the channel brings it. */
    let retired: Owner | null = null;
    let reopenTimer: ReturnType<typeof setTimeout> | undefined;
    const stopped = () =>
      storageFull === null
        ? new OwnerUnreachableError(stopMessage)
        : new StoreQuotaError(storageFull.message);
    const setStatus = (next: ClientStatus) => {
      if (currentStatus === next) return;
      currentStatus = next;
      for (const listener of [...statusListeners]) {
        try {
          listener(next);
        } catch {
          /* Status listeners do not interrupt lifecycle transitions. */
        }
      }
    };
    try {
      owner.accept(activeChannel.port2);
      await client.connect(activeChannel.port1, options.signal);
      options.signal?.throwIfAborted();
      client.onConnectionReset = () => {
        // A reopen under way connects the client to the next owner itself.
        if (closed || replaced !== null || reopening !== null) return;
        const previous = activeChannel;
        const next = createLocalChannel();
        activeChannel = next;
        previous.port1.close();
        previous.port2.close();
        setStatus("reconnecting");
        // Whatever fails here, a closed owner included, must reach the client's waiting requests.
        const connect = async () => {
          owner.accept(next.port2);
          await client.reconnect(next.port1);
        };
        const attempt = connect()
          .then(
            () => {
              if (!closed && replaced === null && !client.gaveUp) setStatus("ready");
            },
            (error: unknown) => {
              if (closed || replaced !== null) return;
              stopMessage = `The local native owner could not reconnect (${error instanceof Error ? error.message : String(error)})`;
              client.giveUp(stopMessage);
              setStatus("unresponsive");
            },
          )
          .finally(() => {
            if (reconnecting === attempt) reconnecting = null;
          });
        reconnecting = attempt;
      };
      const serve = async (next: ReturnType<typeof createLocalChannel>) => {
        const previous = activeChannel;
        activeChannel = next;
        previous.port1.close();
        previous.port2.close();
        owner.accept(next.port2);
        await client.reconnect(next.port1);
      };
      const ended = () => closed || replaced !== null; // Read again after each await.
      /** Nobody is left to serve: another open may take the store. */
      const leave = () => owner.close().catch(() => undefined); // `close` reports its error.
      const reopen = () => {
        if (reopening !== null) return;
        if (ended()) {
          void leave();
          return;
        }
        setStatus("reconnecting");
        retired = owner;
        const attempt = (async () => {
          await owner.close().catch((error: unknown) => {
            console.error("Native owner close before reopening failed", error);
          });
          if (ended()) return;
          // The caller's signal bounded the first open only.
          const again = { ...options };
          delete again.signal;
          owner = await openOwner(again);
          if (ended()) return;
          owner.onReopenDue(reopen, performance.now() + fullStorageTiming.restartMs);
          await serve(createLocalChannel());
          storageFull = null;
          if (!ended() && !client.gaveUp) setStatus("ready");
        })()
          .catch((error: unknown) => {
            if (closed || replaced !== null) return;
            storageFull = quotaRefusal(error);
            stopMessage = `The local native owner could not open again (${error instanceof Error ? error.message : String(error)})`;
            client.giveUp(stopMessage, error instanceof Error ? error : undefined);
            setStatus("unresponsive");
            if (storageFull !== null) reopenTimer = setTimeout(reopen, fullStorageTiming.restartMs);
          })
          .then(() => (ended() ? leave() : undefined))
          .finally(() => {
            if (reopening === attempt) reopening = null;
          });
        reopening = attempt;
      };
      owner.onReopenDue(reopen);
      client.onRequestWhileFull = () => reopening !== null;
      client.onDatabaseReplaced = (error) => {
        replaced = error;
        setStatus("closed");
      };
      client.onStepDown = (reason) => {
        if (closed || replaced !== null || owner === retired) return;
        stopMessage = `The local native owner stopped (${reason})`;
        client.giveUp(stopMessage);
        setStatus("unresponsive");
      };
      const db = new MinnowDatabase(client, {
        get ready() {
          if (closed) return Promise.reject(new ClientClosedError());
          if (replaced !== null) return Promise.reject(replaced);
          const settling = reopening ?? reconnecting;
          if (settling !== null) {
            return settling.then(() => {
              if (closed) throw new ClientClosedError();
              if (replaced !== null) throw replaced;
              if (client.gaveUp) throw stopped();
            });
          }
          return client.gaveUp ? Promise.reject(stopped()) : Promise.resolve();
        },
        status: () =>
          closed || replaced !== null || currentStatus === "closed"
            ? "closed"
            : client.gaveUp && reopening === null
              ? "unresponsive"
              : client.connected && reopening === null
                ? "ready"
                : reconnecting !== null || reopening !== null
                  ? "reconnecting"
                  : "connecting",
        subscribeStatus: (listener) => {
          if (closed || replaced !== null) return () => undefined;
          statusListeners.add(listener);
          return () => {
            statusListeners.delete(listener);
          };
        },
        close: async () => {
          closed = true;
          clearTimeout(reopenTimer);
          setStatus("closed");
          statusListeners.clear();
          try {
            await reopening;
            await owner.close();
          } finally {
            activeChannel.port1.close();
            activeChannel.port2.close();
          }
        },
      });
      Object.defineProperty(db, Symbol.for("minnow.inPageDatabase"), { value: true });
      return db;
    } catch (error) {
      client.close();
      activeChannel.port1.close();
      activeChannel.port2.close();
      await owner.close();
      throw error;
    }
  }
}
