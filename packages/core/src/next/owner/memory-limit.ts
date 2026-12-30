/** The default memory cap of an owner, and of the live results one page keeps (512 MiB). */
export const DEFAULT_MEMORY_LIMIT_BYTES = 512 * 1024 * 1024;

/**
 * The cap when `memoryLimitBytes` is omitted. `DEFAULT_MEMORY_LIMIT_BYTES` unless the platform
 * reports a low-memory device (`navigator.deviceMemory`, in GiB; Chromium reports it in windows
 * and workers, rounded to 0.25–8): 128 MiB at 2 GiB or less, 256 MiB at 4 GiB or less, so a phone
 * keeps headroom for the page and the JavaScript heap. Without the report (Node, Firefox, Safari)
 * it is `DEFAULT_MEMORY_LIMIT_BYTES`.
 */
export function defaultMemoryLimitBytes(
  deviceMemory: unknown = (globalThis as { navigator?: { deviceMemory?: unknown } }).navigator
    ?.deviceMemory,
): number {
  if (typeof deviceMemory !== "number" || !(deviceMemory > 0)) return DEFAULT_MEMORY_LIMIT_BYTES;
  if (deviceMemory <= 2) return 128 * 1024 * 1024;
  if (deviceMemory <= 4) return 256 * 1024 * 1024;
  return DEFAULT_MEMORY_LIMIT_BYTES;
}
