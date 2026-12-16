/// <reference lib="webworker" />
/** SharedWorker broker routing same-tab and cross-tab clients to the single elected owner worker. */
import { installNativeBroker } from "@minnowdb/core/broker";

installNativeBroker(self as unknown as SharedWorkerGlobalScope, navigator.locks);
