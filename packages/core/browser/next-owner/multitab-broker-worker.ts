/** The multi-tab lane's broker SharedWorker, through the shipped entry (`owner/entries/broker`). */
import { installNativeBroker } from "../../dist/next/owner/entries/broker.js";

installNativeBroker(
  self as unknown as { onconnect: ((event: MessageEvent) => void) | null },
  navigator.locks,
);
