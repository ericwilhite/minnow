/** Node-only host diagnostics for the opt-in export bench; never imported by the engine. */
// eslint-disable-next-line no-restricted-imports -- Playwright diagnostics on the local host.
import { readFileSync } from "node:fs";
// eslint-disable-next-line no-restricted-imports -- Playwright diagnostics on the local host.
import { loadavg } from "node:os";

export function hostSample() {
  const pressure = (name: string) => {
    try {
      return readFileSync(`/proc/pressure/${name}`, "utf8").trim();
    } catch {
      return "unavailable";
    }
  };
  return {
    at: new Date().toISOString(),
    load: loadavg(),
    cpu: readFileSync("/proc/stat", "utf8").split("\n")[0],
    memory: readFileSync("/proc/meminfo", "utf8"),
    vm: readFileSync("/proc/vmstat", "utf8"),
    pressure: { cpu: pressure("cpu"), io: pressure("io"), memory: pressure("memory") },
  };
}
