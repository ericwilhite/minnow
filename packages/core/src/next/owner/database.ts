/** Local, no-broker facade over the real native owner. Published default switch is held. */
import { MinnowDatabaseClient } from "./database-client.js";
import type { ClientStatus } from "./api.js";
import { ProtocolClient } from "./client.js";
import { OwnerUnreachableError } from "./errors.js";
import { openNativeOwner, type NativeBootOptions } from "./native-boot.js";
export class MinnowDatabase extends MinnowDatabaseClient {
  static async open(input: NativeBootOptions): Promise<MinnowDatabase> {
    const options = { ...input };
    const owner = await openNativeOwner(options),
      channel = new MessageChannel(),
      client = new ProtocolClient();
    const statusListeners = new Set<(status: ClientStatus) => void>();
    let currentStatus: ClientStatus = "ready";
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
      owner.accept(channel.port2);
      await client.connect(channel.port1, options.signal);
      options.signal?.throwIfAborted();
      client.onStepDown = (reason) => {
        client.giveUp(`The local native owner stopped (${reason})`);
        setStatus("unresponsive");
      };
      return new MinnowDatabase(client, {
        get ready() {
          return client.gaveUp
            ? Promise.reject(new OwnerUnreachableError("The local native owner stopped"))
            : Promise.resolve();
        },
        status: () =>
          currentStatus === "closed"
            ? "closed"
            : client.gaveUp
              ? "unresponsive"
              : client.connected
                ? "ready"
                : "connecting",
        subscribeStatus: (listener) => {
          statusListeners.add(listener);
          return () => {
            statusListeners.delete(listener);
          };
        },
        close: async () => {
          setStatus("closed");
          statusListeners.clear();
          try {
            await owner.close();
          } finally {
            channel.port1.close();
            channel.port2.close();
          }
        },
      });
    } catch (error) {
      client.close();
      channel.port1.close();
      channel.port2.close();
      await owner.close();
      throw error;
    }
  }
}

Object.defineProperty(MinnowDatabase.prototype, Symbol.for("minnow.inPageDatabase"), {
  value: true,
});
