/// <reference lib="webworker" />
// Legacy 0.x Minnow OPFS worker for `--minnow=legacy` comparisons (1.0 uses `next-worker.ts`).
import { attachWorkerHost } from "../../../packages/core/dist/engine/worker-server.js";
import { opfsWorkerStore } from "../../../packages/core/dist/engine/worker-store-opfs.js";

attachWorkerHost(self, opfsWorkerStore);
