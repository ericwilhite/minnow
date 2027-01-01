/**
 * Persistent `--expose-gc` child-process runner for lifetime witness probes.
 *
 * Keeps GC witnesses isolated in a separate Node process with exact V8 flags while amortizing
 * cold Node + TS-strip startup across every `fc.asyncProperty` iteration in a test file.
 */
import { spawn, type ChildProcessWithoutNullStreams } from "node:child_process";
import { createInterface } from "node:readline";

export interface LifetimeWorker<Input, Output> {
  run(input: Input, timeoutMs?: number): Promise<Output>;
  close(): Promise<void>;
}

const DEFAULT_TIMEOUT_MS = 60_000;

export function startLifetimeWorker<Input, Output>(
  nodeArgs: readonly string[],
): LifetimeWorker<Input, Output> {
  const child: ChildProcessWithoutNullStreams = spawn(process.execPath, [...nodeArgs, "--stdio"], {
    stdio: ["pipe", "pipe", "pipe"],
  });
  let stderr = "";
  let exited = false;
  let exitReason = "";
  child.stderr.setEncoding("utf8");
  child.stderr.on("data", (chunk: string) => {
    stderr += chunk;
  });

  const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
  const pending: Array<{
    resolve: (value: Output) => void;
    reject: (error: Error) => void;
    timer: ReturnType<typeof setTimeout>;
  }> = [];

  const rejectAll = (reason: Error): void => {
    while (pending.length > 0) {
      const next = pending.shift();
      if (next !== undefined) {
        clearTimeout(next.timer);
        next.reject(reason);
      }
    }
  };

  lines.on("line", (line) => {
    const next = pending.shift();
    if (next === undefined) return;
    clearTimeout(next.timer);
    try {
      const parsed = JSON.parse(line) as { ok: true; value: Output } | { ok: false; error: string };
      if (parsed.ok) next.resolve(parsed.value);
      else next.reject(new Error(parsed.error));
    } catch (error) {
      next.reject(new Error(`Invalid lifetime probe JSON (${String(error)}): ${line}\n${stderr}`));
    }
  });

  child.stdin.on("error", (error) => {
    exited = true;
    exitReason ||= String(error);
    child.kill("SIGKILL");
    rejectAll(error);
  });
  child.on("error", (error) => {
    exited = true;
    exitReason ||= String(error);
    rejectAll(error);
  });
  child.on("exit", (code, signal) => {
    exited = true;
    exitReason ||= `code=${String(code)}, signal=${String(signal)}`;
    if (pending.length > 0) {
      rejectAll(new Error(`Lifetime probe exited early (${exitReason}): ${stderr}`));
    }
  });

  const isDead = (): boolean =>
    exited || child.exitCode !== null || child.signalCode !== null || child.killed;

  return {
    run(input: Input, timeoutMs = DEFAULT_TIMEOUT_MS): Promise<Output> {
      return new Promise<Output>((resolve, reject) => {
        if (isDead()) {
          reject(new Error(`Lifetime probe is already closed (${exitReason}): ${stderr}`));
          return;
        }
        const entry = {
          resolve,
          reject,
          timer: setTimeout(() => {
            const index = pending.indexOf(entry);
            if (index >= 0) pending.splice(index, 1);
            exited = true;
            exitReason = `timed out after ${String(timeoutMs)} ms`;
            child.kill("SIGKILL");
            reject(new Error(`Lifetime probe ${exitReason}: ${stderr}`));
          }, timeoutMs),
        };
        pending.push(entry);
        child.stdin.write(`${JSON.stringify(input)}\n`);
      });
    },
    async close(): Promise<void> {
      lines.close();
      if (!isDead()) {
        child.stdin.end();
        await new Promise<void>((resolve) => {
          const timer = setTimeout(() => {
            child.kill("SIGKILL");
            resolve();
          }, 5_000);
          child.once("exit", () => {
            clearTimeout(timer);
            resolve();
          });
        });
      }
      rejectAll(new Error("Lifetime probe closed"));
    },
  };
}
