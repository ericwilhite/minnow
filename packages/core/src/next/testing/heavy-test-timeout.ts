/**
 * The test timeout for a file too heavy for vitest.config.ts's 20-second local default, applied
 * with `vi.setConfig({ testTimeout })` rather than as a third `it()` argument — prettier keeps
 * a test call's layout only when that argument is a numeric literal. Locally it is exactly the
 * number given, so a hang still fails fast; on CI it is never below the 300 seconds the config
 * grants every other test there.
 */
export function heavyTestTimeout(localMs: number): number {
  return process.env.CI === undefined ? localMs : Math.max(localMs, 300_000);
}
