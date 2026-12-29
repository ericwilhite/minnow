import { installBroker } from "@minnowdb/core/broker";

installBroker(
  self as unknown as { onconnect: ((event: MessageEvent) => void) | null },
  navigator.locks,
);
