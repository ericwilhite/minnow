/**
 * Worker for the OPFS export bench: build or install the wide table, then run either the one-pass
 * page stream or the production owner-API export series.
 */
import type { ExecutorExportStats } from "../../../scripts/browser-perf/page/executor-export.js";
import { prepareOwnerExport } from "../../../scripts/browser-perf/page/owner-export.js";
import { BlobCache } from "../src/next/format/blob-cache.js";
import { Governor, type EvictableCache } from "../src/next/memory/governor.js";
import type { ChunkDirectory } from "../src/next/page/directory.js";
import { GroupWriter } from "../src/next/page/writer.js";
import { MAX_READ_BYTES, type ExtentRef, type ExtentWriter } from "../src/next/storage/extents.js";
import { createOpfsBackend } from "../src/next/storage/opfs.js";
import { openExtentSpace } from "../src/next/storage/space.js";
import { countingBudget, jsonReachable } from "../src/next/storage/space-test-support.js";
import { PageCache } from "../src/next/storage/page-cache.js";
import { VERIFY_CACHED_BYTES } from "../src/next/storage/verify-cached.js";
import {
  establishWorkingSet,
  exportStream,
  rebaseExtents,
  survivors,
  type ExportGroup,
} from "../../../scripts/browser-perf/page/export-stream.js";
import { installFileStoreFixture } from "../../../scripts/browser-perf/page/opfs-fixture.js";
import { fixtureReviver } from "../../../scripts/browser-perf/page/fixture-json.js";
import { wideSpec } from "../../../scripts/browser-perf/page/wide-data.js";
import { typeOf, vectorOf } from "../../../scripts/browser-perf/page/wide-vectors.js";
import { webLocks } from "../src/next/web-locks.js";

const MiB = 1024 * 1024;
const GROUP = 65_536;

export type ExportRequest =
  | { readonly op: "install-fixture"; readonly dir: string; readonly base: string }
  | {
      readonly op: "build";
      readonly dir: string;
      readonly rows: number;
      /** Groups generated; the rest are byte copies of them at new addresses. */
      readonly distinct: number;
    }
  | {
      readonly op: "export";
      readonly dir: string;
      readonly groups: readonly ExportGroup[];
      /** A group the export does not read: the measured hot set comes from it. */
      readonly outside: ExportGroup;
      readonly once: boolean;
      readonly ownerAPI?: boolean;
      readonly readaheadKiB: number;
      /** Row-window readahead across all columns (export-stream.ts `windowBytes`); 0: per column. */
      readonly windowMiB?: number;
      readonly capMiB: number;
      readonly passes: number;
      /** Brackets the passes with console.profile / profileEnd (the spec's CDP profiler). */
      readonly profile?: boolean;
      readonly auditWorkingSet?: boolean;
      readonly mode?: "pages" | "scan";
      readonly resultPort?: MessagePort;
    }
  | { readonly op: "series-open"; readonly request: Extract<ExportRequest, { op: "export" }> }
  | { readonly op: "series-pass"; readonly request: Extract<ExportRequest, { op: "export" }> }
  | { readonly op: "series-close" }
  | { readonly op: "remove"; readonly dir: string };

export interface BuildResult {
  readonly groups: ExportGroup[];
  readonly generatedGroups: number;
  readonly dataBytes: number;
  readonly ms: number;
}

export interface ExportPass {
  /** Whether the cached-bytes guard ran (it re-hashes every release: never time with it on). */
  readonly verifying: boolean;
  readonly rows: number;
  readonly ms: number;
  readonly loadMs: number;
  readonly openMs: number;
  readonly loads: number;
  readonly platformReads: number;
  readonly governorPeakMiB: number;
  readonly cacheResidentMiB: number;
  /** Idle pooled one-pass buffers at the end of the pass (charged to the cache). */
  readonly poolMiB: number;
  /** The page cache's protected segment before the export and after this pass. */
  readonly protectedBeforeMiB: number;
  readonly protectedAfterMiB: number;
  /** After the last pass, everything but the hot set's size evicted: what survived (else null). */
  readonly kept: { hot: string; scanned: string } | null;
  readonly readMiB: number;
  readonly mode: "pages" | "scan";
  readonly executorStats?: ExecutorExportStats;
  readonly series?: {
    readonly requestedBuffers?: number;
    readonly reusedBuffers?: number;
    readonly returnPoolMiB?: number;
    readonly returnHits?: number;
    readonly returnAccepted?: number;
    readonly timeOrigin: number;
    readonly pass: number;
    readonly governorMiB: number;
    readonly poolMiB: number;
    readonly residentMiB: number;
  };
  readonly afterWorkerClose?: { governorMiB: number; poolMiB: number; residentMiB: number };
}

const scope = self as unknown as {
  postMessage(message: unknown): void;
  addEventListener(type: "message", listener: (event: MessageEvent<unknown>) => void): void;
};

async function directory(name: string): Promise<FileSystemDirectoryHandle> {
  const root = await navigator.storage.getDirectory();
  const base = await root.getDirectoryHandle("next-export", { create: true });
  return await base.getDirectoryHandle(name, { create: true });
}

const locks = webLocks(navigator.locks);

async function open(
  name: string,
  governor: Governor | null,
  registered?: (cache: EvictableCache) => void,
) {
  const backend = createOpfsBackend({
    directory: await directory(name),
    name: `next-export:${name}`,
    locks,
  });
  const lease = await backend.acquire({ timeoutMs: 10_000 });
  const session = await backend.open(lease);
  // Root ownership must transfer from this governor's ordinary startup credit, not
  // a counting budget. Read-only exports need no later startup allocation.
  const startup =
    governor === null
      ? null
      : await governor.admit({
          label: "export extent startup",
          minimumBytes: 8 * MiB,
          spillable: true,
        });
  try {
    const space = await openExtentSpace(session, {
      reachable: jsonReachable,
      budget: startup ?? countingBudget(Number.POSITIVE_INFINITY),
      registerCache: (cache) => {
        // Extent space also registers retained metadata; the hot-set audit must evict page data.
        if (cache instanceof PageCache) registered?.(cache);
        return governor === null
          ? { charge: () => true, release: () => undefined }
          : governor.registerCache(cache);
      },
    });
    return { lease, session, space };
  } finally {
    startup?.close();
  }
}

/** Acceptance setup only: every cached group was independently generated by the real writer. */
async function installFixture(dir: string, base: string): Promise<BuildResult> {
  const start = performance.now();
  const response = await fetch(base + "manifest.json");
  if (!response.ok) throw new Error("Missing fixture manifest");
  const manifest = (await response.json()) as {
    generatedGroups: number;
    files: Array<{ name: string; bytes: number }>;
  };
  const folder = await directory(dir);
  await installFileStoreFixture({
    directory: folder,
    name: `next-export:${dir}`,
    locks,
    files: manifest.files,
    read: (name) => fetch(base + name),
  });
  const descriptors = await fetch(base + "groups.json");
  if (!descriptors.ok) throw new Error("Missing fixture descriptors");
  const groups = JSON.parse(await descriptors.text(), fixtureReviver) as ExportGroup[];
  if (groups.length !== manifest.generatedGroups || groups.some((g) => g.chunks.length !== 200))
    throw new Error("Fixture group mismatch");
  return {
    groups,
    generatedGroups: manifest.generatedGroups,
    dataBytes: manifest.files.find((f) => f.name === "data")?.bytes ?? 0,
    ms: performance.now() - start,
  };
}

async function build(dir: string, rows: number, distinct: number): Promise<BuildResult> {
  const started = performance.now();
  const { lease, session, space } = await open(dir, null);
  const spec = wideSpec(200);
  const types = spec.map((column) => typeOf(column));
  const generated: Array<ExportGroup & { readonly extents: readonly ExtentRef[] }> = [];
  const groups: ExportGroup[] = [];
  const extents: ExtentRef[] = [];
  // Each group is published (reachable from the root), as a flush would leave it.
  const publish = (writer: ExtentWriter) =>
    space.publish(new TextEncoder().encode(JSON.stringify({ extents })), {
      writers: [writer],
      retired: [],
    });
  for (let first = 0, index = 0; first < rows; first += GROUP, index++) {
    const count = Math.min(GROUP, rows - first);
    const writer = space.beginWrite(`group ${String(first)}`);
    const source = generated[index % Math.max(1, distinct)];
    if (index >= distinct && source?.rows === count) {
      // A byte copy of a generated group's extents at new addresses.
      const moved = new Map<number, ExtentRef>();
      for (const extent of source.extents) {
        const bytes = new Uint8Array(extent.length);
        await session.readDataInto(extent.offset, bytes);
        const parts: Uint8Array[] = [];
        for (let at = 0; at < bytes.length; at += MiB)
          parts.push(bytes.subarray(at, Math.min(bytes.length, at + MiB)));
        const written = await writer.write(parts);
        moved.set(extent.offset, written.extent);
        extents.push(written.extent);
      }
      groups.push({ rows: count, chunks: rebaseExtents(source.chunks, moved) });
    } else {
      const group = new GroupWriter({
        columns: spec.map((_, k) => ({ columnId: k + 1, type: types[k] ?? { kind: "int64" } })),
        writer,
      });
      await group.append(
        spec.map((column, k) =>
          vectorOf(column, types[k] ?? { kind: "int64" }, first, count, rows),
        ),
        count,
      );
      const written = await group.finish();
      extents.push(...written.extents);
      generated.push({ rows: count, chunks: written.columns, extents: written.extents });
      groups.push({ rows: count, chunks: written.columns });
    }
    await publish(writer);
  }
  const dataBytes = space.stats.dataBytes;
  await space.close();
  await lease.release();
  return { groups, generatedGroups: generated.length, dataBytes, ms: performance.now() - started };
}

async function runExport(request: Extract<ExportRequest, { op: "export" }>): Promise<ExportPass[]> {
  const governor = new Governor(request.capMiB * MiB);
  let cache: EvictableCache | null = null;
  const { lease, space } = await open(request.dir, governor, (registered) => {
    cache = registered;
  });
  const directories = new BlobCache<ChunkDirectory>((evictable) =>
    governor.registerCache(evictable),
  );
  const grant = await governor.admit({ label: "export", minimumBytes: 32 * MiB, spillable: true });
  const first = request.groups[0];
  if (first === undefined) throw new Error("no groups");
  const working =
    request.auditWorkingSet === false
      ? null
      : await establishWorkingSet(space, first, request.outside, {
          budget: grant,
          directories,
        });
  const protectedBefore = space.stats.cache.protectedBytes / MiB;
  const passes: ExportPass[] = [];
  if (request.profile === true) console.profile("export");
  for (let pass = 0; pass < request.passes; pass++) {
    const readsBefore = space.stats.cache.platformReads;
    const result = await exportStream(space, request.groups, {
      budget: grant,
      directories,
      once: request.once,
      readahead: request.readaheadKiB * 1024,
      windowBytes: (request.windowMiB ?? 0) * MiB,
    });
    passes.push({
      mode: "pages",
      readMiB: MAX_READ_BYTES / MiB,
      verifying: VERIFY_CACHED_BYTES,
      ...result,
      platformReads: space.stats.cache.platformReads - readsBefore,
      governorPeakMiB: governor.peakBytes / MiB,
      cacheResidentMiB: space.stats.cache.residentBytes / MiB,
      poolMiB: space.stats.cache.poolBytes / MiB,
      protectedBeforeMiB: protectedBefore,
      protectedAfterMiB: space.stats.cache.protectedBytes / MiB,
      kept: null,
    });
  }
  if (request.profile === true) {
    console.profileEnd("export");
    // Let the profile reach the inspector before the page terminates this worker.
    await new Promise((resolve) => setTimeout(resolve, 1500));
  }
  const evictable = cache as EvictableCache | null;
  const last = passes.at(-1);
  if (last !== undefined && working !== null) {
    if (!(evictable instanceof PageCache))
      throw new Error("Hot-set audit requires the actual PageCache");
    const left = survivors(space, evictable, working);
    passes[passes.length - 1] = {
      ...last,
      kept: {
        hot: `${String(left.hot)}/${String(working.hot.length)}`,
        scanned: `${String(left.scanned)}/${String(working.scanned.length)}`,
      },
    };
  }
  grant.close();
  directories.clear();
  await space.close();
  const afterWorkerClose = {
    governorMiB: governor.usedBytes / MiB,
    poolMiB: space.stats.cache.poolBytes / MiB,
    residentMiB: space.stats.cache.residentBytes / MiB,
  };
  if (
    afterWorkerClose.governorMiB !== 0 ||
    afterWorkerClose.poolMiB !== 0 ||
    afterWorkerClose.residentMiB !== 0
  )
    throw new Error("Bench memory charge survived worker close");
  const final = passes.at(-1);
  if (final) passes[passes.length - 1] = { ...final, afterWorkerClose };
  await lease.release();
  return passes;
}

/** Bench-only actor: one worker, OPFS handles, governor and page pool across queries. */
let series: {
  readonly opened: Awaited<ReturnType<typeof open>>;
  readonly governor: Governor;
  readonly owner: ReturnType<typeof prepareOwnerExport>;
  pass: number;
  busy: boolean;
} | null = null;

function seriesStats() {
  if (series === null) throw new Error("No open export series");
  return {
    timeOrigin: performance.timeOrigin,
    pass: series.pass,
    governorMiB: series.governor.usedBytes / MiB,
    poolMiB: series.opened.space.stats.cache.poolBytes / MiB,
    residentMiB: series.opened.space.stats.cache.residentBytes / MiB,
  };
}

async function seriesPass(
  request: Extract<ExportRequest, { op: "export" }>,
): Promise<ExportPass[]> {
  const active = series;
  if (!active || active.busy) throw new Error("No idle export series");
  if (request.mode !== "scan" || request.passes !== 1 || !request.ownerAPI)
    throw new Error("Series requires one production owner-API scan");
  active.busy = true;
  const { space } = active.opened,
    { governor } = active;
  try {
    const reads = space.stats.cache.platformReads;
    if (request.profile) {
      performance.mark("minnow-export-start");
      console.profile("export");
    }
    let result;
    try {
      const pending = active.owner.arm();
      scope.postMessage({ id: activeControlId, t: "owner-start" });
      result = await pending;
    } finally {
      if (request.profile) {
        console.profileEnd("export");
        performance.mark("minnow-export-end");
      }
    }
    active.pass++;
    if (request.profile) await new Promise((resolve) => setTimeout(resolve, 150));
    return [
      {
        ...result,
        mode: "scan",
        readMiB: MAX_READ_BYTES / MiB,
        verifying: VERIFY_CACHED_BYTES,
        platformReads: space.stats.cache.platformReads - reads,
        governorPeakMiB: governor.peakBytes / MiB,
        cacheResidentMiB: space.stats.cache.residentBytes / MiB,
        poolMiB: space.stats.cache.poolBytes / MiB,
        protectedBeforeMiB: 0,
        protectedAfterMiB: space.stats.cache.protectedBytes / MiB,
        kept: null,
        series: {
          ...seriesStats(),
          ...active.owner.returnStats(),
        },
      },
    ];
  } finally {
    active.busy = false;
  }
}

async function handle(request: ExportRequest): Promise<unknown> {
  switch (request.op) {
    case "series-open": {
      if (series) throw new Error("Export series already open");
      const governor = new Governor(request.request.capMiB * MiB);
      const opened = await open(request.request.dir, governor);
      series = {
        governor,
        opened,
        owner: prepareOwnerExport(opened.space, request.request.groups, {
          governor,
          port:
            request.request.resultPort ??
            (() => {
              throw new Error("Missing owner port");
            })(),
          memory: () => ({
            governorHeld: governor.usedBytes,
            idlePool: opened.space.stats.cache.poolBytes,
            cacheResident: opened.space.stats.cache.residentBytes,
            cachePinned: opened.space.stats.cache.pinnedBytes,
          }),
        }),
        pass: 0,
        busy: false,
      };
      return seriesStats();
    }
    case "series-pass":
      return seriesPass(request.request);
    case "series-close": {
      const active = series;
      if (!active || active.busy) throw new Error("No idle export series to close");
      series = null;
      await active.owner.close();
      try {
        await active.opened.space.close();
      } finally {
        await active.opened.lease.release();
      }
      if (active.governor.usedBytes !== 0) throw new Error("Export series leaked a charge");
      return {
        governorMiB: active.governor.usedBytes / MiB,
        poolMiB: active.opened.space.stats.cache.poolBytes / MiB,
        residentMiB: active.opened.space.stats.cache.residentBytes / MiB,
      };
    }
    case "install-fixture":
      return installFixture(request.dir, request.base);
    case "build":
      return build(request.dir, request.rows, request.distinct);
    case "export":
      return runExport(request);
    case "remove": {
      const root = await navigator.storage.getDirectory();
      const base = await root.getDirectoryHandle("next-export", { create: true });
      await base.removeEntry(request.dir, { recursive: true }).catch(() => undefined);
      return null;
    }
  }
}

let activeControlId = -1;
scope.addEventListener("message", (event: MessageEvent<unknown>) => {
  const { id, request } = event.data as { id: number; request: ExportRequest };
  activeControlId = id;
  handle(request).then(
    (result) => {
      scope.postMessage({ id, result });
    },
    (error: unknown) => {
      scope.postMessage({
        id,
        error: error instanceof Error ? `${error.name}: ${error.message}` : String(error),
      });
    },
  );
});
scope.postMessage("next-export-ready");
