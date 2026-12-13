/// <reference lib="webworker" />
import { installNativeBroker } from "@minnowdb/core/broker";

installNativeBroker(self as unknown as SharedWorkerGlobalScope, navigator.locks);
