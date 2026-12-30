/// <reference lib="webworker" />
import { installBroker } from "../../../packages/core/src/next/owner/entries/broker.ts";
import type { LockQuery } from "../../../packages/core/src/next/owner/broker.ts";

installBroker(
  self as unknown as { onconnect: ((event: MessageEvent) => void) | null },
  navigator.locks as unknown as LockQuery,
);
