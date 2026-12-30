/**
 * Vitest setup of every unit suite: each scan buffer is held to what was reserved for it.
 *
 * A scan reserves `growthFor` before it decodes, so a decode never takes more than that.
 */
import { ColumnTarget } from "../packages/core/src/next/exec/column-target.ts";

const { decode } = ColumnTarget.prototype;
ColumnTarget.prototype.decode = function (this: ColumnTarget, pages, spec) {
  const held = this.chargedBytes,
    reserved = this.growthFor(pages, spec),
    vector = decode.call(this, pages, spec),
    taken = this.chargedBytes - held;
  if (taken > reserved)
    throw new Error(
      `A decode of ${this.type.kind} took ${String(taken)} bytes with ${String(reserved)} reserved`,
    );
  return vector;
};
