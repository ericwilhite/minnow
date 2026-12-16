/// <reference lib="webworker" />
import { installNativeBroker } from "../../../packages/core/src/next/owner/entries/broker.ts";
import type { LockQuery } from "../../../packages/core/src/next/owner/broker.ts";

installNativeBroker(
  self as unknown as { onconnect: ((event: MessageEvent) => void) | null },
  navigator.locks as unknown as LockQuery,
);
