/// <reference lib="webworker" />
/** SharedWorker broker routing same-tab and cross-tab clients to the single elected owner worker. */
import { installBroker } from "@minnowdb/core/broker";

installBroker(self as unknown as SharedWorkerGlobalScope, navigator.locks);
