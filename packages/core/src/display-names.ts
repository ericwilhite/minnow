/**
 * How a message shows a name the engine made for itself. `engine/minted-names.ts` mints those
 * names as NUL, a label, NUL; this leaf only renders them, so an error class that formats its
 * message (next/'s `PlanningError`) can do so without loading the front end. It imports nothing.
 */

/** The character no SQL text next/ accepts holds. */
export const NUL = "\u0000";

const MINTED = new RegExp(`${NUL}([^${NUL}]*)${NUL}?`, "gu");

/**
 * `text` with each minted name rendered readably, as `(kind parts)`, for a message a user reads.
 * A user's own names are left as they are.
 */
export function displayNames(text: string): string {
  return text.includes(NUL) ? text.replace(MINTED, "($1)") : text;
}
