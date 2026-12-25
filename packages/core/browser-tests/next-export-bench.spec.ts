/**
 * OPFS export benchmark on Chromium (opt-in: MINNOW_NEXT_EXPORT_BENCH=1; MINNOW_EXPORT_ROWS,
 * default 1,048,576; MINNOW_EXPORT_DISTINCT, default 4). Writes or installs a 200-column table
 * in a dedicated worker (browser/next-export-worker.ts) on the persistent profile on disk:
 *
 * - MINNOW_EXPORT_OWNER_API=1 (used by `benchmark:export:gate-a` and nightly CI): five cold
 *   exports through ProtocolClient.exportStream -> OwnerServer -> SQL lowering -> production
 *   executor/result path in one persistent owner. MINNOW_EXPORT_GATE_A=1 loads the verified
 *   fixture from MINNOW_EXPORT_FIXTURE_DIR / _SEED / _HASH.
 * - MINNOW_EXPORT_FOCUS=1 (used by `benchmark:export`): Gate A's page-stream configuration
 *   (cold ×5, warm ×5, plus one profiled warm pass).
 * - Default: cold/warm readahead sweep and a cached second pass.
 */
// eslint-disable-next-line no-restricted-imports -- Node-only Playwright bench (cache control, /proc); never shipped.
import { execFileSync } from "node:child_process";
// eslint-disable-next-line no-restricted-imports -- Node-only Playwright bench (cache control, /proc); never shipped.
import { readdirSync, readFileSync, statSync } from "node:fs";
// eslint-disable-next-line no-restricted-imports -- Node-only Playwright bench (cache control, /proc); never shipped.
import { join } from "node:path";
import { expect, type CDPSession, type Page } from "@playwright/test";
import { hostSample } from "./export-diagnostics.js";
import { requireWorkerOpfs, test } from "./fixtures.js";

type Run = typeof import("../browser/next-export-run.js");
const RUN = "/packages/core/browser/next-export-run.ts";
const MiB = 1024 * 1024;
/** Clock ticks per second of /proc's utime and stime (Linux USER_HZ). */
const CLOCK_TICKS = 100;
/** A warm pass needs at least this share of the store's files resident when it starts. */
const WARM_SHARE = 0.98;
const WINDOW_MIB = 64;

const GATE_A = process.env.MINNOW_EXPORT_GATE_A === "1";
const DISTINCT = Number(process.env.MINNOW_EXPORT_DISTINCT ?? 4);
const OWNER_API = process.env.MINNOW_EXPORT_OWNER_API === "1";
const FOCUS = process.env.MINNOW_EXPORT_FOCUS === "1";

/** Every file under the profile's OPFS storage ("File System"). */
function opfsFiles(profile: string): string[] {
  const out: string[] = [];
  const walk = (dir: string, inside: boolean): void => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const path = join(dir, entry.name);
      const under = inside || entry.name === "File System";
      if (entry.isDirectory()) walk(path, under);
      else if (under && entry.isFile()) out.push(path);
    }
  };
  walk(profile, false);
  return out;
}

const totalBytes = (files: readonly string[]): number =>
  files.reduce((sum, file) => sum + statSync(file).size, 0);

/** Bytes of `files` resident in the OS page cache. */
function resident(files: readonly string[]): number {
  let bytes = 0;
  for (const file of files) {
    const out = execFileSync("fincore", ["--bytes", "--noheadings", "--output", "RES", file], {
      encoding: "utf8",
    });
    bytes += Number(out.trim()) || 0;
  }
  return bytes;
}

/** Flushes `files` and drops their pages from the OS page cache. */
function dropCache(files: readonly string[]): void {
  for (const file of files) execFileSync("sync", [file]);
  for (const file of files)
    execFileSync("dd", [`if=${file}`, "iflag=nocache", "count=0", "status=none"]);
}

/** The processes of the browser running `profile`, by pid: [kind, rss bytes]. */
function chromeProcesses(profile: string): Map<number, { kind: string; rss: number }> {
  const table = new Map<number, { ppid: number; cmdline: string; rss: number }>();
  for (const name of readdirSync("/proc")) {
    const pid = Number(name);
    if (!Number.isInteger(pid)) continue;
    try {
      const stat = readFileSync(`/proc/${name}/stat`, "utf8");
      const ppid = Number(stat.slice(stat.lastIndexOf(")") + 2).split(" ")[1]);
      const cmdline = readFileSync(`/proc/${name}/cmdline`, "utf8").replaceAll("\0", " ");
      const rss = /VmRSS:\s+(\d+) kB/u.exec(readFileSync(`/proc/${name}/status`, "utf8"));
      table.set(pid, { ppid, cmdline, rss: Number(rss?.[1] ?? 0) * 1024 });
    } catch {
      // The process exited while it was being read.
    }
  }
  const roots = [...table].filter(
    ([, process]) =>
      process.cmdline.includes(`--user-data-dir=${profile}`) &&
      !process.cmdline.includes("--type="),
  );
  const out = new Map<number, { kind: string; rss: number }>();
  const add = (pid: number): void => {
    const process = table.get(pid);
    if (process === undefined || out.has(pid)) return;
    out.set(pid, {
      kind: /--type=(\S+)/u.exec(process.cmdline)?.[1] ?? "browser",
      rss: process.rss,
    });
    for (const [child, entry] of table) if (entry.ppid === pid) add(child);
  };
  for (const [pid] of roots) add(pid);
  return out;
}

/** CPU seconds (utime + stime) of each dedicated-worker thread of the renderers, by thread id. */
function workerThreadCpu(profile: string): Map<string, number> {
  const out = new Map<string, number>();
  for (const [pid, process] of chromeProcesses(profile)) {
    if (process.kind !== "renderer") continue;
    let tasks: string[];
    try {
      tasks = readdirSync(`/proc/${String(pid)}/task`);
    } catch {
      continue;
    }
    for (const tid of tasks)
      try {
        const comm = readFileSync(`/proc/${String(pid)}/task/${tid}/comm`, "utf8");
        if (!comm.startsWith("DedicatedWorker")) continue;
        const stat = readFileSync(`/proc/${String(pid)}/task/${tid}/stat`, "utf8");
        const fields = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
        out.set(`${String(pid)}/${tid}`, (Number(fields[11]) + Number(fields[12])) / CLOCK_TICKS);
      } catch {
        // The thread ended while it was being read.
      }
  }
  return out;
}

const rendererRss = (profile: string): number =>
  [...chromeProcesses(profile).values()]
    .filter((process) => process.kind === "renderer")
    .reduce((sum, process) => sum + process.rss, 0);

interface CpuProfile {
  readonly nodes: ReadonlyArray<{
    readonly id: number;
    readonly callFrame: { readonly functionName: string; readonly url: string };
  }>;
  readonly samples: readonly number[];
  readonly timeDeltas: readonly number[];
}

/**
 * The page's dedicated workers through CDP (auto-attach, non-flat sessions): their JS heap, and a
 * CPU profile of a pass that brackets itself with console.profile / profileEnd.
 */
async function workers(page: Page, profileDirectory: string) {
  const cdp: CDPSession = await page.context().newCDPSession(page);
  const sessions = new Set<string>();
  const pending = new Map<number, (value: unknown) => void>();
  const profiles: CpuProfile[] = [];
  const profileCpuSeconds: number[] = [];
  const starts = new Map<string, Map<string, number>>();
  let next = 1;
  let external = 0;
  const send = (sessionId: string, method: string, params: object = {}): Promise<unknown> => {
    const id = next++;
    const answer = new Promise<unknown>((resolve) => {
      pending.set(id, resolve);
      setTimeout(() => {
        pending.delete(id);
        resolve(null);
      }, 1000);
    });
    cdp
      .send("Target.sendMessageToTarget", {
        sessionId,
        message: JSON.stringify({ id, method, params }),
      })
      .catch(() => undefined);
    return answer;
  };
  cdp.on("Target.attachedToTarget", (event) => {
    if (event.targetInfo.type !== "worker") return;
    sessions.add(event.sessionId);
    void send(event.sessionId, "Profiler.enable")
      .then(() =>
        send(event.sessionId, "Profiler.setSamplingInterval", {
          interval: OWNER_API ? 1_000_000 : 500,
        }),
      )
      .then(() =>
        OWNER_API ? send(event.sessionId, "Runtime.runIfWaitingForDebugger") : undefined,
      );
  });
  cdp.on("Target.detachedFromTarget", (event) => {
    sessions.delete(event.sessionId);
  });
  cdp.on("Target.receivedMessageFromTarget", (event) => {
    const message = JSON.parse(event.message) as {
      id?: number;
      method?: string;
      result?: unknown;
      params?: { profile?: CpuProfile };
    };
    if (message.method === "Profiler.consoleProfileStarted")
      starts.set(event.sessionId, workerThreadCpu(profileDirectory));
    if (message.method === "Profiler.consoleProfileFinished" && message.params?.profile) {
      profiles.push(message.params.profile);
      const before = starts.get(event.sessionId);
      let used = 0;
      for (const [tid, seconds] of workerThreadCpu(profileDirectory))
        if (before?.has(tid)) used += seconds - (before.get(tid) ?? seconds);
      profileCpuSeconds.push(used);
      starts.delete(event.sessionId);
    }
    if (message.id === undefined) return;
    pending.get(message.id)?.(message.result ?? null);
    pending.delete(message.id);
  });
  let ok = true;
  try {
    await cdp.send("Target.setAutoAttach", {
      autoAttach: true,
      waitForDebuggerOnStart: OWNER_API,
      flatten: false,
    });
  } catch {
    ok = false;
  }
  return {
    ok,
    profiles,
    profileCpuSeconds,
    async memory() {
      const page = await cdp.send("Runtime.getHeapUsage");
      const workers = await Promise.all(
        [...sessions].map((session) => send(session, "Runtime.getHeapUsage")),
      );
      return { page, workers };
    },
    async collectWorkers() {
      for (const session of sessions) await send(session, "HeapProfiler.collectGarbage");
    },
    async collectPage() {
      const before = await cdp.send("Runtime.getHeapUsage");
      await cdp.send("HeapProfiler.collectGarbage");
      const after = await cdp.send("Runtime.getHeapUsage");
      return { before, after };
    },
    async heap(): Promise<number> {
      let used = 0;
      for (const sessionId of sessions) {
        const result = (await send(sessionId, "Runtime.getHeapUsage")) as {
          usedSize?: number;
          backingStorageSize?: number;
        } | null;
        used += result?.usedSize ?? 0;
        external = Math.max(external, result?.backingStorageSize ?? 0);
      }
      return used;
    },
    takeExternal(): number {
      const seen = external;
      external = 0;
      return seen;
    },
  };
}

/** Self time by function (name and file), largest first, as shares of the profile. */
function selfTimes(profile: CpuProfile, top: number): string[] {
  const byNode = new Map<number, string>();
  for (const node of profile.nodes) {
    const file = node.callFrame.url.split("/").at(-1)?.split("?")[0] ?? "";
    byNode.set(node.id, `${node.callFrame.functionName || "(anonymous)"} ${file}`.trim());
  }
  const totals = new Map<string, number>();
  let all = 0;
  profile.samples.forEach((id, k) => {
    const delta = profile.timeDeltas[k] ?? 0;
    const name = byNode.get(id) ?? "?";
    totals.set(name, (totals.get(name) ?? 0) + delta);
    all += delta;
  });
  return [...totals]
    .sort((a, b) => b[1] - a[1])
    .slice(0, top)
    .map(([name, micros]) => `${((100 * micros) / all).toFixed(1)}% ${name}`);
}

/** Sequential read throughput of `file` through the OS page cache with dd (MB/s). */
function ddRead(file: string): number {
  const started = performance.now();
  execFileSync("dd", [`if=${file}`, "of=/dev/null", "bs=1M", "status=none"]);
  return statSync(file).size / 1e6 / ((performance.now() - started) / 1000);
}

interface Row {
  readonly label: string;
  readonly residentBeforeMiB: number;
  readonly rows: number;
  readonly rowsPerSecond: number;
  readonly readMiB: number;
  readonly mode: "pages" | "scan";
  readonly executorStats?: Awaited<ReturnType<Run["exportPass"]>>[number]["executorStats"];
  readonly afterWorkerClose?: Awaited<ReturnType<Run["exportPass"]>>[number]["afterWorkerClose"];
  readonly seconds: number;
  readonly exportMs: number;
  readonly loadShare: number | null;
  readonly mbPerSecond: number;
  readonly platformReads: number;
  readonly governorPeakMiB: number;
  readonly cacheResidentMiB: number;
  readonly poolMiB: number;
  readonly backingStoragePeakMiB: number;
  readonly arrayBufferPeakMiB: number;
  readonly protectedMiB: string;
  readonly hotKept: string;
  readonly scannedKept: string;
  readonly rendererCampaignGrowthMiB: number;
  readonly rendererRssBaselineMiB: number;
  readonly rendererRssAbsolutePeakMiB: number;
  readonly rendererRssPeakMiB: number;
  readonly workerHeapPeakMiB: number;
  readonly workerCpuSeconds: number;
  readonly exportCpuSeconds?: number;
  readonly exportRowsPerCpuSecond?: number;
  readonly rowsPerCpuSecond: number;
  readonly series?: unknown;
  readonly memoryAfter?: unknown;
  readonly rendererRssEndMiB?: number;
  readonly host?: unknown;
  readonly fixture?: unknown;
}

test.describe("rebuild core export on OPFS (bench)", () => {
  test("SELECT * over the wide table: cold, warm and cached, readahead, memory", async ({
    page,
    browserName,
  }, info) => {
    test.skip(process.env.MINNOW_NEXT_EXPORT_BENCH !== "1", "opt-in bench");
    test.skip(browserName !== "chromium", "measured on Chromium (CDP and /proc)");
    test.setTimeout(60 * 60_000);
    const rows = Number(process.env.MINNOW_EXPORT_ROWS ?? 1_048_576);
    if (!Number.isInteger(rows) || rows < 1 || !Number.isInteger(DISTINCT) || DISTINCT < 1)
      throw new Error("Export rows/distinct must be positive integers");
    await page.goto("/packages/core/browser/next-export.html");
    await requireWorkerOpfs(page);
    const profile = info.outputPath("storage-profile");
    const targets = await workers(page, profile);

    const exported = Math.ceil(rows / 65_536);
    const built = GATE_A
      ? await page.evaluate(async (url) => ((await import(url)) as Run).installFixture(), RUN)
      : await page.evaluate(
          async ([url, count, distinct]) => ((await import(url)) as Run).build(count, distinct),
          [RUN, rows + 65_536, DISTINCT] as const,
        );
    const fixture = GATE_A
      ? {
          seed: Number(process.env.MINNOW_EXPORT_FIXTURE_SEED),
          hash: process.env.MINNOW_EXPORT_FIXTURE_HASH,
          independent: true,
        }
      : {
          independent: built.generatedGroups === built.groups,
          generatedGroups: built.generatedGroups,
          label: "profile/comparison fixture; may copy generated groups",
        };
    const files = opfsFiles(profile);
    const onDisk = totalBytes(files);
    console.log(
      `built ${String(rows)} rows × 200 in ${(built.ms / 1000).toFixed(0)} s: ${String(built.groups)} groups, data ${(built.dataBytes / MiB).toFixed(0)} MiB, OPFS files ${(onDisk / MiB).toFixed(0)} MiB in ${String(files.length)} files`,
    );

    const largest = [...files].sort((a, b) => statSync(b).size - statSync(a).size)[0] ?? "";
    dropCache(files);
    const device = { coldMBps: Math.round(ddRead(largest)), warmMBps: Math.round(ddRead(largest)) };
    console.log(
      `dd of the data file: cold ${String(device.coldMBps)} MB/s, warm ${String(device.warmMBps)} MB/s`,
    );

    const seriesOpen = OWNER_API
      ? await page.evaluate(
          async ([url, groups]) => ((await import(url)) as Run).openSeries(groups, 512),
          [RUN, exported] as const,
        )
      : undefined;
    const seriesMemoryBefore = OWNER_API ? await targets.memory() : undefined;
    const campaignRendererBaselineMiB = rendererRss(profile) / MiB;
    const results: Row[] = [];
    const measure = async (
      label: string,
      cold: boolean,
      warm: boolean,
      options: Parameters<Run["exportPass"]>[0],
    ): Promise<void> => {
      if (cold) dropCache(files);
      if (warm) for (const file of files) ddRead(file);
      const residentBefore = resident(files);
      const share = residentBefore / onDisk;
      const established = !warm || share >= WARM_SHARE;
      const hostBefore = OWNER_API ? hostSample() : undefined;
      const rssBefore = rendererRss(profile);
      let rssPeak = rssBefore;
      let heapPeak = 0;
      const threadsBefore = workerThreadCpu(profile);
      const passCpu = new Map<string, number>();
      targets.takeExternal();
      const sampling = { on: true };
      const sampler = (async () => {
        while (sampling.on) {
          rssPeak = Math.max(rssPeak, rendererRss(profile));
          for (const [tid, seconds] of workerThreadCpu(profile))
            passCpu.set(tid, Math.max(0, seconds - (threadsBefore.get(tid) ?? 0)));
          heapPeak = Math.max(heapPeak, await targets.heap());
          await new Promise((resolve) => setTimeout(resolve, 200));
        }
      })();
      const profilesBefore = targets.profiles.length;
      const passes = await page
        .evaluate(async ([url, run]) => ((await import(url)) as Run).exportPass(run), [
          RUN,
          options,
        ] as const)
        .finally(() => {
          sampling.on = false;
        });
      await sampler;
      const pass = passes.at(-1);
      if (pass === undefined) throw new Error("no pass");
      expect(pass.verifying, "the cached-bytes guard re-hashes every release").toBe(false);
      if (options.mode === "scan") {
        expect(pass.executorStats?.path).toBe("production-owner-api");
        expect(pass.executorStats?.frames).toBeGreaterThan(0);
        expect(pass.executorStats?.transferredBuffers).toBeGreaterThan(0);
        expect(pass.executorStats?.readWindowPolicy).toBe("executor-default");
        expect(pass.executorStats?.profile.operators.some((op) => op.op === "scan")).toBe(true);
      }
      if (pass.kept !== null && options.once) {
        const [hot, expectedHot] = pass.kept.hot.split("/").map(Number);
        const [scanned] = pass.kept.scanned.split("/").map(Number);
        expect(hot, "one-pass export must preserve the protected hot set").toBe(expectedHot);
        expect(scanned, "hot-set audit must evict probationary scanned pages").toBe(0);
      }
      const bytes = (built.dataBytes * pass.rows) / (rows + 65_536);
      const cpuSeconds = [...passCpu.values()].reduce((sum, seconds) => sum + seconds, 0);
      const exportCpu = targets.profileCpuSeconds.at(-1);
      if (OWNER_API && options.profile) {
        expect(targets.profiles).toHaveLength(profilesBefore + 1);
        expect(exportCpu).toBeDefined();
      }
      const backingStoragePeakMiB = Math.round(targets.takeExternal() / MiB);
      const row: Row = {
        ...(GATE_A ? { fixture } : {}),
        ...(pass.series
          ? {
              series: pass.series,
              memoryAfter: await targets.memory(),
              rendererRssEndMiB: rendererRss(profile) / MiB,
            }
          : {}),
        ...(options.profile && exportCpu !== undefined
          ? {
              exportCpuSeconds: exportCpu,
              exportRowsPerCpuSecond: exportCpu > 0 ? pass.rows / exportCpu : 0,
            }
          : {}),
        ...(hostBefore ? { host: { before: hostBefore, after: hostSample() } } : {}),
        label: established
          ? label
          : `${label.replace("warm", "partial residency")} (${(100 * share).toFixed(0)}% resident)`,
        residentBeforeMiB: Math.round(residentBefore / MiB),
        rows: pass.rows,
        readMiB: pass.readMiB,
        mode: pass.mode,
        ...(pass.executorStats ? { executorStats: pass.executorStats } : {}),
        ...(pass.afterWorkerClose ? { afterWorkerClose: pass.afterWorkerClose } : {}),
        rowsPerSecond: Math.round(pass.rows / (pass.ms / 1000)),
        seconds: Number((pass.ms / 1000).toFixed(1)),
        exportMs: pass.ms,
        loadShare: pass.mode !== "pages" ? null : Number((pass.loadMs / pass.ms).toFixed(2)),
        mbPerSecond: Math.round(bytes / 1e6 / (pass.ms / 1000)),
        platformReads: pass.platformReads,
        governorPeakMiB: Math.round(pass.governorPeakMiB),
        cacheResidentMiB: Number(pass.cacheResidentMiB.toFixed(1)),
        poolMiB: Number(pass.poolMiB.toFixed(1)),
        backingStoragePeakMiB,
        arrayBufferPeakMiB: backingStoragePeakMiB,
        protectedMiB: `${pass.protectedBeforeMiB.toFixed(1)} → ${pass.protectedAfterMiB.toFixed(1)}`,
        hotKept: pass.kept?.hot ?? "",
        scannedKept: pass.kept?.scanned ?? "",
        rendererCampaignGrowthMiB: rssPeak / MiB - campaignRendererBaselineMiB,
        rendererRssBaselineMiB: rssBefore / MiB,
        rendererRssAbsolutePeakMiB: rssPeak / MiB,
        rendererRssPeakMiB: Math.round((rssPeak - rssBefore) / MiB),
        workerHeapPeakMiB: Math.round(heapPeak / MiB),
        workerCpuSeconds: Number(cpuSeconds.toFixed(2)),
        rowsPerCpuSecond: cpuSeconds > 0 ? Math.round(pass.rows / cpuSeconds) : 0,
      };
      results.push(row);
      console.log(JSON.stringify(row));
    };

    const base = { once: true, capMiB: 512, passes: 1, groups: exported };
    if (OWNER_API) {
      for (let round = 0; round < 5; round++)
        await measure(`cold persistent candidate scan round ${String(round)}`, true, false, {
          ...base,
          persistent: true,
          ownerAPI: true,
          readaheadKiB: 256,
          auditWorkingSet: false,
          profile: true,
          mode: "scan",
        });
    } else if (FOCUS) {
      const perColumn = { ...base, readaheadKiB: 256 };
      const windowed = { ...base, readaheadKiB: 256, windowMiB: WINDOW_MIB };
      for (let run = 1; run <= 5; run++) {
        await measure(`cold, readahead 256 KiB, run ${String(run)}`, true, false, perColumn);
        await measure(
          `cold, window ${String(WINDOW_MIB)} MiB, run ${String(run)}`,
          true,
          false,
          windowed,
        );
      }
      for (let run = 1; run <= 5; run++) {
        await measure(`warm, readahead 256 KiB, run ${String(run)}`, false, true, perColumn);
        await measure(
          `warm, window ${String(WINDOW_MIB)} MiB, run ${String(run)}`,
          false,
          true,
          windowed,
        );
      }
    } else {
      for (const readaheadKiB of [0, 64, 256, 1024])
        await measure(`cold, readahead ${String(readaheadKiB)} KiB`, true, false, {
          ...base,
          readaheadKiB,
        });
      for (const readaheadKiB of [0, 256, 1024])
        await measure(`warm, readahead ${String(readaheadKiB)} KiB`, false, true, {
          ...base,
          readaheadKiB,
        });
      await measure("cold, once off, readahead 256 KiB", true, false, {
        ...base,
        once: false,
        readaheadKiB: 256,
      });
      await measure("cached (pass 2, 4 groups, once off)", false, false, {
        once: false,
        capMiB: 1024,
        passes: 2,
        groups: 4,
        readaheadKiB: 256,
      });
    }
    if (!OWNER_API)
      await measure(`warm, window ${String(WINDOW_MIB)} MiB, profiled`, false, true, {
        ...base,
        readaheadKiB: 256,
        windowMiB: WINDOW_MIB,
        profile: true,
      });
    for (const [index, profile] of targets.profiles.entries()) {
      await info.attach(`export-cpu-${String(index)}`, {
        body: JSON.stringify(profile),
        contentType: "application/json",
      });
    }
    const recorded = OWNER_API ? undefined : targets.profiles.at(-1);
    const hotspots = recorded === undefined ? [] : selfTimes(recorded, 15);
    console.log(`warm pass profile (self time):\n  ${hotspots.join("\n  ")}`);

    const seriesBeforeCollection = OWNER_API
      ? { memory: await targets.memory(), rendererMiB: rendererRss(profile) / MiB }
      : undefined;
    if (OWNER_API) {
      await targets.collectPage();
      await targets.collectWorkers();
    }
    const seriesAfterCollection = OWNER_API
      ? { memory: await targets.memory(), rendererMiB: rendererRss(profile) / MiB }
      : undefined;
    const seriesClose = OWNER_API
      ? await page.evaluate(async (url) => ((await import(url)) as Run).closeSeries(), RUN)
      : undefined;
    const seriesAfterClose = OWNER_API
      ? { memory: await targets.memory(), rendererMiB: rendererRss(profile) / MiB }
      : undefined;
    const gcRssBefore = rendererRss(profile);
    const campaignGc = OWNER_API ? await targets.collectPage() : undefined;
    const gcRssAfter = rendererRss(profile);
    const report = {
      fixture,
      rows,
      ...(OWNER_API
        ? {
            series: {
              scope:
                "one renderer and worker, space, governor and pool across five rounds; no forced GC between passes; collection only after campaign",
              outputRecycling: true,
              open: seriesOpen,
              memoryBefore: seriesMemoryBefore,
              beforeCollection: seriesBeforeCollection,
              afterCollection: seriesAfterCollection,
              close: seriesClose,
              afterClose: seriesAfterClose,
            },
          }
        : {}),
      pageBootstrap: "export-only",
      built,
      opfsBytes: onDisk,
      generatedGroups: built.generatedGroups,
      exportedRows: results[0]?.rows,
      exportedGroups: exported,
      governorCapMiB: base.capMiB,
      rowWindowMiB: OWNER_API ? null : WINDOW_MIB,
      heapSampling: targets.ok,
      campaignRendererBaselineMiB,
      campaignRendererPeakMiB: Math.max(...results.map((r) => r.rendererRssAbsolutePeakMiB)),
      ...(OWNER_API
        ? {
            scanAdapter:
              "Production ProtocolClient.exportStream -> OwnerServer -> composeEngine -> real SQL lowering -> Executor/ResultSink/ResultChannel. Fixture catalog and immutable snapshot descriptors exclude B3 root discovery; client row objects excluded. Wall time includes exportStream call through iteration, frame releases and done. CPU is worker only.",
            cpuSamplingIntervalUs: 1_000_000,
            rounds: 5,
            scanProfile: false,
            coldOnly: false,
          }
        : {}),
      device,
      hotspots,
      profileHotspots: OWNER_API ? [] : targets.profiles.map((profile) => selfTimes(profile, 30)),
      ...(campaignGc
        ? {
            afterCampaignGc: {
              rendererBeforeMiB: gcRssBefore / MiB,
              rendererAfterMiB: gcRssAfter / MiB,
              page: campaignGc,
            },
          }
        : {}),
      results,
    };
    await info.attach("export-bench", {
      body: JSON.stringify(report, null, 2),
      contentType: "application/json",
    });
    console.log(`EXPORT_BENCH ${JSON.stringify(report)}`);
    await page.evaluate(async (url) => ((await import(url)) as Run).remove(), RUN);
  });
});
