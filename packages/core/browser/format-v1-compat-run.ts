/**
 * Page side of browser-tests/format-v1-compat.spec.ts: runs one frozen 1.0 image through a fresh
 * dedicated worker (format-v1-compat-worker.ts), where OPFS sync access handles exist.
 */
import type { CompatRequest, CompatResult } from "./format-v1-compat-worker.js";

export async function runFrozenFixture(request: CompatRequest): Promise<CompatResult> {
  const worker = new Worker(new URL("./format-v1-compat-worker.ts", import.meta.url), {
    type: "module",
  });
  try {
    return await new Promise<CompatResult>((resolve, reject) => {
      worker.onmessage = (
        event: MessageEvent<{ ok: true; result: CompatResult } | { ok: false; error: string }>,
      ) => {
        if (event.data.ok) resolve(event.data.result);
        else reject(new Error(event.data.error));
      };
      worker.onerror = (event) => {
        reject(new Error(`Worker failed: ${event.message}`));
      };
      worker.postMessage(request);
    });
  } finally {
    worker.terminate();
  }
}
