/** Browser-worker adapter over the existing connector. No engine, backend or worker URL default. */
import { connectClient, type ClientConnectionOptions } from "./client-connect.js";
import { workerOwner } from "./connector.js";
import type { MinnowDatabaseClient } from "./database-client.js";
import type { HostContext } from "./election.js";

export interface WorkerClientOptions extends Omit<ClientConnectionOptions, "startOwner"> {
  /** Application-relative worker wrapper; it explicitly installs one native store recipe. */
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
