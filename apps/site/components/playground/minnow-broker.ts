/// <reference lib="webworker" />
import { installBroker } from "@minnowdb/core/broker";

installBroker(self as unknown as SharedWorkerGlobalScope, navigator.locks);
