/**
 * In-process database client backed by a local owner.
 *
 * ## Full storage
 * An owner that storage refused space answers reads and refuses writes until it is closed and
 * opened again (`Owner.onReopenDue`). This database does that itself, on the same client: requests
 * made meanwhile wait and go to the new owner. If the disk is too full even to open, requests fail
 * with `StoreQuotaError` and the open is tried again, each time later (`RestartPace`); those made
 * during a try wait for it. So it is when storage stopped answering: the try waited long enough.
 * After any other error the open is tried again as well, while requests wait, until the tries come
 * as seldom as they get: then requests fail and the tries go on. What would fail the same way each
 * time (startup-errors.ts) ends this database.
 */
import { reportListenerError } from "../report-error.js";
import { StoreQuotaError, quotaRefusal, storageUnresponsive } from "../storage-errors.js";
import { MinnowDatabaseClient } from "./database-client.js";
import type { ClientStatus } from "./api.js";
import { ProtocolClient } from "./client.js";
import { ClientClosedError, DatabaseReplacedError, OwnerUnreachableError } from "./errors.js";
import { createLocalChannel } from "./local-channel.js";
import { notBefore, RestartPace } from "./full-storage-timing.js";
import { openOwner, type Owner, type OwnerBootOptions } from "./native-boot.js";
import { isTerminalStartupError } from "./startup-errors.js";
export class MinnowDatabase extends MinnowDatabaseClient {
  static async open(input: OwnerBootOptions): Promise<MinnowDatabase> {
    const options = { ...input };
    const pace = new RestartPace();
    pace.started();
    let owner = await openOwner(options);
    let activeChannel = createLocalChannel();
    const client = new ProtocolClient(
      options.memoryLimitBytes === undefined ? {} : { liveMemoryBytes: options.memoryLimitBytes },
    );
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
    /** `close()` was called: a reopen that waits between two tries (`wake` ends that) gives up. */
    let closing = false;
    let wake: (() => void) | null = null;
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
        } catch (error) {
          reportListenerError(error);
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
      const whenDue = (then: () => void) => {
        notBefore(pace.due, (timer) => (reopenTimer = timer), then);
      };
      /** The next owner; null when nobody is left to serve. */
      const openAgain = async (): Promise<Owner | null> => {
        // The caller's signal bounded the first open only.
        const again = { ...options };
        delete again.signal;
        const givesUp = () => closing || pace.slowest; // Read again after each await.
        while (!ended()) {
          pace.started();
          try {
            return await openOwner(again);
          } catch (error) {
            if (
              isTerminalStartupError(error) ||
              quotaRefusal(error) !== null ||
              storageUnresponsive(error) !== null ||
              givesUp()
            )
              throw error;
            console.error("Native owner could not open again; trying again", error);
            await new Promise<void>((resolve) => {
              wake = resolve;
              whenDue(resolve);
            });
            if (closing) throw error;
          }
        }
        return null;
      };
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
          const next = await openAgain();
          if (next === null) return;
          owner = next;
          if (ended()) return;
          owner.onReopenDue(reopen, pace.due);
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
            if (!closing && (storageFull !== null || !isTerminalStartupError(error)))
              whenDue(reopen);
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
        closing: () => {
          closing = true;
          wake?.();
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
