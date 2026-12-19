/** Local, no-broker facade over the real native owner. Published default switch is held. */
import { MinnowDatabaseClient } from "./database-client.js";
import type { ClientStatus } from "./api.js";
import { ProtocolClient } from "./client.js";
import { ClientClosedError, DatabaseReplacedError, OwnerUnreachableError } from "./errors.js";
import { createLocalChannel } from "./local-port.js";
import { openOwner, type OwnerBootOptions } from "./native-boot.js";
export class MinnowDatabase extends MinnowDatabaseClient {
  static async open(input: OwnerBootOptions): Promise<MinnowDatabase> {
    const options = { ...input };
    const owner = await openOwner(options);
    let activeChannel = createLocalChannel();
    const client = new ProtocolClient();
    const statusListeners = new Set<(status: ClientStatus) => void>();
    let currentStatus: ClientStatus = "ready";
    let closed = false;
    let replaced: DatabaseReplacedError | null = null;
    let reconnecting: Promise<void> | null = null;
    let stopMessage = "The local native owner stopped";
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
        if (closed || replaced !== null) return;
        const previous = activeChannel;
        const next = createLocalChannel();
        activeChannel = next;
        previous.port1.close();
        previous.port2.close();
        setStatus("reconnecting");
        owner.accept(next.port2);
        const attempt = client
          .reconnect(next.port1)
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
      client.onDatabaseReplaced = (error) => {
        replaced = error;
        setStatus("closed");
      };
      client.onStepDown = (reason) => {
        if (closed || replaced !== null) return;
        stopMessage = `The local native owner stopped (${reason})`;
        client.giveUp(stopMessage);
        setStatus("unresponsive");
      };
      const db = new MinnowDatabase(client, {
        get ready() {
          if (closed) return Promise.reject(new ClientClosedError());
          if (replaced !== null) return Promise.reject(replaced);
          if (reconnecting !== null) {
            return reconnecting.then(() => {
              if (closed) throw new ClientClosedError();
              if (replaced !== null) throw replaced;
              if (client.gaveUp) throw new OwnerUnreachableError(stopMessage);
            });
          }
          return client.gaveUp
            ? Promise.reject(new OwnerUnreachableError(stopMessage))
            : Promise.resolve();
        },
        status: () =>
          closed || replaced !== null || currentStatus === "closed"
            ? "closed"
            : client.gaveUp
              ? "unresponsive"
              : client.connected
                ? "ready"
                : reconnecting !== null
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
          setStatus("closed");
          statusListeners.clear();
          try {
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
