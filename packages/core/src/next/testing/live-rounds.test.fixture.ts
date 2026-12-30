/** The value of a result of one row and one INTEGER column, read from its frame. */
import type { FramePayload } from "../owner/frame.js";

export function decodeFlatValue(frames: readonly FramePayload[]): number {
  const column = frames[0]?.columns[0];
  const flat = column?.form === "constant" ? column.value : column;
  if (flat?.form !== "flat" || flat.data.layout !== "i32") throw new Error("Not one INTEGER");
  return flat.data.values[0] ?? Number.NaN;
}
