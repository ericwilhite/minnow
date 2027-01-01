import { expect, it } from "vitest";
import { startLifetimeWorker } from "./lifetime-worker.js";

it("preserves timeout reason across subsequent runs and kills the hung child", async () => {
  const worker = startLifetimeWorker(["-e", "setInterval(() => {}, 10_000)", "--"]);
  try {
    await expect(worker.run({ a: 1 }, 50)).rejects.toThrow(/timed out after 50 ms/u);
    // Let the SIGKILL exit event land so we prove `exitReason` is not overwritten by it.
    await new Promise((resolve) => setTimeout(resolve, 200));
    await expect(worker.run({ a: 2 }, 50)).rejects.toThrow(/timed out after 50 ms/u);
  } finally {
    await worker.close();
  }
});

it("rejects immediately on closed-stdin EPIPE without waiting for the timeout", async () => {
  // The child closes fd 0 only after reading the first request and replies, proving deterministically
  // that stdin is closed before the second run writes.
  const worker = startLifetimeWorker([
    "-e",
    "const fs=require('node:fs'); fs.readSync(0,Buffer.alloc(64)); fs.closeSync(0); console.log(JSON.stringify({ok:true,value:1})); setTimeout(()=>{},10_000)",
    "--",
  ]);
  try {
    await expect(worker.run({ a: 1 }, 5_000)).resolves.toBe(1);
    const started = performance.now();
    await expect(worker.run({ a: 2 }, 5_000)).rejects.toThrow(/EPIPE/u);
    expect(performance.now() - started).toBeLessThan(1_000);
  } finally {
    await worker.close();
  }
});

it("rejects immediately after signal termination without hanging on close()", async () => {
  const worker = startLifetimeWorker([
    "-e",
    "setTimeout(() => process.kill(process.pid, 'SIGKILL'), 30)",
    "--",
  ]);
  try {
    const started = performance.now();
    await expect(worker.run({ a: 1 }, 5_000)).rejects.toThrow(/SIGKILL|exited|closed|EPIPE/u);
    await expect(worker.run({ a: 2 }, 5_000)).rejects.toThrow(/already closed/u);
    await worker.close();
    expect(performance.now() - started).toBeLessThan(1_500);
  } finally {
    await worker.close();
  }
});
