/** The multi-tab lane's broker SharedWorker, through the shipped entry (`owner/entries/broker`). */
import { installBroker } from "../../dist/next/owner/entries/broker.js";

installBroker(
  self as unknown as { onconnect: ((event: MessageEvent) => void) | null },
  navigator.locks,
);
