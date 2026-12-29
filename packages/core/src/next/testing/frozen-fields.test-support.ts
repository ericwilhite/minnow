/** Compares what this build sends with the list of what 1.0.0 reads (`frozen-wire.test-support.ts`). */
import { expect } from "vitest";

export const REASON =
  "tabs of Minnow 1.0.0 are still open when this build loads and cannot be updated: without this " +
  "they and this build cannot hand the database over. Add fields; never rename, retype or drop one.";

/** Each field of the frozen message is in the sent one, with the same type; null fits any. */
export function expectFields(sent: object | undefined, frozen: object, what: string): void {
  expect(sent, `${what} is no longer sent: ${REASON}`).toBeDefined();
  for (const [field, value] of Object.entries(frozen) as Array<[string, unknown]>) {
    const now = (sent as Record<string, unknown>)[field];
    const same = now === null || value === null ? now !== undefined : typeof now === typeof value;
    expect(same, `${what}.${field} is ${typeof now} now: ${REASON}`).toBe(true);
    if (field === "t" || field === "reason") expect(now).toBe(value);
    if (value !== null && typeof value === "object" && !Array.isArray(value))
      expectFields(now as object, value, `${what}.${field}`);
  }
}
