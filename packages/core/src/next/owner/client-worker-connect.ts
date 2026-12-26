/** Browser worker client connector. */
import { connectClient, type ClientConnectionOptions } from "./client-connect.js";
import { workerOwner } from "./connector.js";
import type { MinnowDatabaseClient } from "./database-client.js";
import type { HostContext } from "./election.js";

export interface WorkerClientOptions extends Omit<ClientConnectionOptions, "startOwner"> {
  /** Factory creating the application's dedicated owner Web Worker. */
  readonly createOwnerWorker: () => Worker;
  readonly platform: HostContext["platform"];
}

export function connectWorkerClient(options: WorkerClientOptions): MinnowDatabaseClient {
  const { createOwnerWorker, platform, ...connection } = options;
  // Capture before asynchronous election. Callers cannot retarget lifecycle policy mid-start.
  const capturedPlatform = { ...platform };
  return connectClient({
    ...connection,
    startOwner: workerOwner(createOwnerWorker, capturedPlatform),
  });
}
