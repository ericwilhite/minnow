// With a fresh production export served by tests/serve-dist.mjs, run
// pnpm exec node apps/site/scripts/capture-home-benchmark.mjs http://127.0.0.1:4186/
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { writeFile } from "node:fs/promises";
import { setTimeout as delay } from "node:timers/promises";
import { cpus, platform, release } from "node:os";
import { chromium } from "@playwright/test";
import { format } from "prettier";

// Sample Chromium's renderer RSS from outside the browser. In-process memory dumps can
// stall until a busy worker yields, missing spikes during synchronous Wasm calls.
// A fresh browser with one blank same-origin page keeps the worker, its nested workers and
// their Wasm allocations in a single renderer. Include setup, verification and cleanup.
const sampleIntervalMs = 100;
const runs = 3;
const mean = (values) => values.reduce((sum, value) => sum + value, 0) / values.length;

async function sampleRun(workerUrl, request) {
  const browser = await chromium.launch();
  try {
    const page = await browser.newPage();
    await page.route("**/memory-test", (route) =>
      route.fulfill({
        contentType: "text/html",
        headers: {
          "Cross-Origin-Opener-Policy": "same-origin",
          "Cross-Origin-Embedder-Policy": "require-corp",
        },
        body: "<!doctype html><title>Memory test</title>",
      }),
    );
    await page.goto(new URL("/memory-test", workerUrl).href);
    await page.unrouteAll();
    assert(await page.evaluate(() => crossOriginIsolated));
    const trace = await browser.newBrowserCDPSession();
    async function renderer() {
      const { processInfo } = await trace.send("SystemInfo.getProcessInfo");
      const renderers = processInfo.filter((p) => p.type === "renderer");
      assert.equal(renderers.length, 1);
      return renderers[0].id;
    }
    const pid = await renderer();
    function residentBytes() {
      // BSD and Linux ps both report RSS in KiB.
      const kib = Number(
        execFileSync("ps", ["-o", "rss=", "-p", String(pid)], { encoding: "utf8" }).trim(),
      );
      assert(Number.isFinite(kib) && kib > 0);
      return kib * 1024;
    }
    const samples = [residentBytes()];
    let running = true;
    const run = page
      .evaluate(
        ({ workerUrl, request }) =>
          new Promise((resolve, reject) => {
            const worker = new Worker(workerUrl);
            const timer = setTimeout(() => reject(new Error("Benchmark timed out")), 180_000);
            worker.onerror = (event) => reject(new Error(event.message));
            worker.onmessage = ({ data }) => {
              if (data.kind === "progress") return;
              clearTimeout(timer);
              if (data.kind === "failure") reject(new Error(data.error.message));
              if (data.kind === "success") resolve(data.result);
            };
            worker.postMessage(request);
          }),
        { workerUrl, request },
      )
      .finally(() => {
        running = false;
      });
    async function sample() {
      while (running) {
        await delay(sampleIntervalMs);
        if (running) samples.push(residentBytes());
      }
    }
    const [result] = await Promise.all([run, sample()]);
    assert.equal(result.queries.length, 3);
    assert.equal(result.samples, 7);
    for (const query of result.queries) {
      assert(query.verified && Number.isFinite(query.ms) && query.ms > 0, JSON.stringify(query));
    }
    assert.equal(await renderer(), pid);
    assert(samples.length > 2, `Only ${samples.length} samples for ${request.payload}`);
    const value = {
      baselineBytes: samples[0],
      peakBytes: Math.max(...samples),
      samples: samples.length,
    };
    assert(value.peakBytes > value.baselineBytes);
    console.log(
      request.payload.size,
      request.payload.engine,
      result.queries.map((q) => q.ms.toFixed(3)),
      Math.round((value.peakBytes - value.baselineBytes) / 1048576),
      "MiB",
    );
    return { result, memory: value };
  } finally {
    await browser.close();
  }
}

const url = new URL("/#benchmark", process.argv[2]);
assert(
  ["localhost", "127.0.0.1"].includes(url.hostname),
  "Serve the local production export first",
);
const browser = await chromium.launch();
try {
  const page = await browser.newPage();
  // Resolve the production worker URL and wire version via the public control. Intercept
  // the first request before it can download any engine. Each sample gets a fresh browser.
  await page.addInitScript(() => {
    const send = Worker.prototype.postMessage;
    Worker.prototype.postMessage = function (request, ...args) {
      if (request?.operation === "homeReads") {
        window.homeRequest = request;
        return;
      }
      return send.call(this, request, ...args);
    };
  });
  await page.goto(url.href);
  const panel = page.getByRole("region", { name: "Browser benchmark" });
  const firstWorker = page.waitForEvent("worker");
  await panel.getByRole("button", { name: "Download and run locally" }).click();
  await page.getByRole("button", { name: /Run benchmark ·/ }).click();
  const workerUrl = (await firstWorker).url();
  await page.waitForFunction(() => !!window.homeRequest);
  const request = await page.evaluate(() => window.homeRequest);
  await page.close();

  const results = {};
  const memory = {};
  let sql;
  for (const [size, rows] of [
    ["small", 50_000],
    ["large", 500_000],
  ]) {
    results[size] = {};
    memory[size] = {};
    for (const engine of ["minnow", "sqlite", "duckdb", "pglite", "turso", "indexeddb"]) {
      const samples = [];
      for (let i = 0; i < runs; i++) {
        const sample = await sampleRun(workerUrl, {
          ...request,
          payload: { engine, size, capture: true },
        });
        const { result } = sample;
        assert.equal(result.rows, rows);
        assert.deepEqual(
          result.queries.map((q) => q.id),
          ["q4", "q5", "q7"],
        );
        const statements = Object.fromEntries(result.queries.map((q) => [q.id, q.sql]));
        sql ??= statements;
        assert.deepEqual(
          statements,
          engine === "indexeddb" ? { q4: null, q5: null, q7: null } : sql,
        );
        samples.push(sample);
      }
      const first = samples[0].result;
      results[size][engine] = {
        ...first,
        queries: first.queries.map(({ id }, index) => {
          const mediansMs = samples.map(({ result }) => result.queries[index].ms);
          return { id, verified: true, ms: mean(mediansMs), mediansMs };
        }),
      };
      memory[size][engine] = samples.map((sample) => sample.memory);
    }
  }
  const capture = {
    recordedAt: new Date().toISOString(),
    cpu: cpus()[0].model,
    os:
      platform() === "darwin"
        ? `macOS ${execFileSync("sw_vers", ["-productVersion"], { encoding: "utf8" }).trim()}`
        : `${platform()} ${release()}`,
    browser: `Chromium ${browser.version()}`,
    runs,
    sql,
    results,
    sampleIntervalMs,
    memoryMetric: "renderer RSS increase",
    memory,
  };
  await writeFile(
    new URL("../components/home/recorded.json", import.meta.url),
    await format(JSON.stringify(capture), { parser: "json", printWidth: 100 }),
  );
  console.log("Recorded 36 verified averages", capture.browser, capture.cpu, capture.recordedAt);
} finally {
  await browser.close();
}
