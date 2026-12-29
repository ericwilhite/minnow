/**
 * Page side of the OPFS export bench (browser-tests/next-export-bench.spec.ts): builds or installs
 * the wide table once in a dedicated worker (next-export-worker.ts), keeps its group descriptions
 * here, and runs either fresh-worker page-stream passes or a persistent owner-API series.
 */
import { payloadBytes } from "../src/next/owner/frame.js";
import { ExportClient } from "../src/next/testing/export-client.js";
import type { BuildResult, ExportPass, ExportRequest } from "./next-export-worker.js";

const DIR = "wide";
let built: BuildResult | null = null;
let seriesWorker: Worker | null = null;
let seriesOwner: ExportClient | null = null;
let nextRequest = 1;

async function withWorker<T>(request: ExportRequest): Promise<T> {
  const url = new URL("./next-export-worker.ts", import.meta.url);
  const persistent =
    request.op === "series-open" || request.op === "series-pass" || request.op === "series-close";
  if (request.op === "series-open" && seriesWorker) throw new Error("Export series already open");
  const reused = persistent && seriesWorker !== null;
  const worker = reused && seriesWorker ? seriesWorker : new Worker(url, { type: "module" });
  const id = nextRequest++;
  const job =
    request.op === "export"
      ? request
      : request.op === "series-pass" || request.op === "series-open"
        ? request.request
        : null;
  const results = request.op === "series-open" ? new MessageChannel() : null;
  let onMessage: ((event: MessageEvent<unknown>) => void) | undefined;
  let onError: ((event: ErrorEvent) => void) | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let succeeded = false;
  try {
    const answer = await new Promise<T>((resolve, reject) => {
      let receivedRows = 0,
        receivedFrames = 0,
        receivedBytes = 0;
      let ownerRun: Promise<number> | null = null;
      timer = setTimeout(() => {
        reject(new Error("export worker did not start"));
      }, 20_000);
      const send = () => {
        if (timer !== undefined) clearTimeout(timer);
        if (results && request.op === "series-open") {
          worker.postMessage(
            {
              id,
              request: {
                op: "series-open",
                request: { ...request.request, resultPort: results.port2 },
              },
            },
            [results.port2],
          );
        } else worker.postMessage({ id, request });
      };
      onError = (event) => {
        if (timer !== undefined) clearTimeout(timer);
        reject(new Error(`export worker error: ${event.message}`));
      };
      worker.addEventListener("error", onError);
      onMessage = (event: MessageEvent<unknown>) => {
        if (event.data === "next-export-ready") {
          if (!reused) send();
          return;
        }
        const data = event.data as { id?: number; result?: unknown; error?: string; t?: string };
        if (data.id === id && data.t === "owner-start") {
          ownerRun = (async () => {
            if (!seriesOwner || !job) throw new Error("Owner client is not connected");
            const start = performance.now();
            const stream = seriesOwner.exportStream("SELECT * FROM t");
            for await (const frame of stream.frames) {
              if (
                frame.payload.columns.length !== job.groups[0]?.chunks.length ||
                frame.payload.columns.some((c) => c.length !== frame.payload.rowCount)
              )
                throw new Error("Malformed owner API frame");
              receivedRows += frame.payload.rowCount;
              receivedFrames++;
              receivedBytes += payloadBytes(frame.payload);
              frame.release();
            }
            const summary = await stream.done;
            if (summary.rowCount !== receivedRows) throw new Error("Owner API summary disagrees");
            return performance.now() - start;
          })();
          ownerRun.catch(reject);
          return;
        }
        if (data.id !== id) return;
        if (data.error !== undefined) reject(new Error(data.error));
        else if (request.op === "series-pass") {
          if (!ownerRun) {
            reject(new Error("Missing owner API iteration"));
            return;
          }
          ownerRun
            .then((ms) => {
              const passes = data.result as ExportPass[],
                pass = passes.at(-1);
              if (
                pass?.rows !== receivedRows ||
                pass.executorStats?.frames !== receivedFrames ||
                pass.executorStats.wireBytes !== receivedBytes
              )
                throw new Error("Owner API transport totals disagree");
              resolve(passes.map((p, k) => (k === passes.length - 1 ? { ...p, ms } : p)) as T);
            })
            .catch(reject);
        } else resolve(data.result as T);
      };
      worker.addEventListener("message", onMessage);
      if (reused) send();
    });
    if (request.op === "series-open") {
      seriesWorker = worker;
      if (results) {
        seriesOwner = new ExportClient();
        await seriesOwner.connect(results.port1);
      }
    }
    succeeded = true;
    return answer;
  } finally {
    if (timer !== undefined) clearTimeout(timer);
    if (onMessage) worker.removeEventListener("message", onMessage);
    if (onError) worker.removeEventListener("error", onError);
    if (!(request.op === "series-open" && succeeded)) results?.port1.close();
    if (!persistent || request.op === "series-close" || !succeeded) {
      if (!succeeded) {
        seriesOwner?.close();
        seriesOwner = null;
      }
      worker.terminate();
      if (seriesWorker === worker) seriesWorker = null;
    }
  }
}

/**
 * Writes `rows` rows × 200 columns into OPFS (replacing any earlier table): `distinct` groups
 * generated, the rest byte copies of them at new addresses.
 */
export async function build(
  rows: number,
  distinct: number,
): Promise<{ groups: number; generatedGroups: number; dataBytes: number; ms: number }> {
  await withWorker({ op: "remove", dir: DIR });
  built = await withWorker<BuildResult>({ op: "build", dir: DIR, rows, distinct });
  return {
    groups: built.groups.length,
    generatedGroups: built.generatedGroups,
    dataBytes: built.dataBytes,
    ms: built.ms,
  };
}

/** Acceptance image import, outside export timings; Node validated its SHA256 inventory. */
export async function installFixture(): Promise<{
  groups: number;
  generatedGroups: number;
  dataBytes: number;
  ms: number;
}> {
  await withWorker({ op: "remove", dir: DIR });
  built = await withWorker<BuildResult>({
    op: "install-fixture",
    dir: DIR,
    base: new URL("/__gate_a_fixture/", location.href).href,
  });
  return {
    groups: built.groups.length,
    generatedGroups: built.generatedGroups,
    dataBytes: built.dataBytes,
    ms: built.ms,
  };
}

/** One export of the first `groups` groups (all by default). */
export async function exportPass(options: {
  readonly persistent?: boolean;
  readonly ownerAPI?: boolean;
  readonly once: boolean;
  readonly readaheadKiB: number;
  readonly windowMiB?: number;
  readonly capMiB: number;
  readonly passes: number;
  readonly groups?: number;
  readonly profile?: boolean;
  readonly auditWorkingSet?: boolean;
  readonly mode?: "pages" | "scan";
}): Promise<ExportPass[]> {
  if (built === null) throw new Error("build the table first");
  if (options.ownerAPI && !options.persistent)
    throw new Error("Owner API timing requires a persistent series");
  const groups = built.groups.slice(0, options.groups ?? built.groups.length);
  const tail = built.groups.at(-1);
  // The measured hot set comes from a group the export does not read, when there is one.
  const outside = tail !== undefined && !groups.includes(tail) ? tail : groups.at(-1);
  if (outside === undefined) throw new Error("no groups");
  const request: Extract<ExportRequest, { op: "export" }> = {
    op: "export",
    dir: DIR,
    groups,
    outside,
    once: options.once,
    ...(options.ownerAPI ? { ownerAPI: true } : {}),
    readaheadKiB: options.readaheadKiB,
    ...(options.windowMiB === undefined ? {} : { windowMiB: options.windowMiB }),
    capMiB: options.capMiB,
    passes: options.passes,
    ...(options.mode === undefined ? {} : { mode: options.mode }),
    ...(options.profile === true ? { profile: true } : {}),
    ...(options.auditWorkingSet === false ? { auditWorkingSet: false } : {}),
  };
  return withWorker(options.persistent ? { op: "series-pass", request } : request);
}

export async function openSeries(groups: number, capMiB: number): Promise<unknown> {
  if (built === null) throw new Error("Build first");
  const selected = built.groups.slice(0, groups),
    outside = built.groups.at(-1);
  if (!outside) throw new Error("No group");
  return withWorker({
    op: "series-open",
    request: {
      op: "export",
      dir: DIR,
      groups: selected,
      outside,
      capMiB,
      once: true,
      readaheadKiB: 256,
      mode: "scan",
      passes: 1,
      auditWorkingSet: false,
      ownerAPI: true,
    },
  });
}

export async function closeSeries(): Promise<unknown> {
  seriesOwner?.close();
  seriesOwner = null;
  return withWorker({ op: "series-close" });
}

export async function remove(): Promise<void> {
  built = null;
  await withWorker({ op: "remove", dir: DIR });
}
