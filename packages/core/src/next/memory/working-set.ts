/** Complete minimum admission through the governor's native group and idle-credit APIs. */
import type { Grant, MemoryGovernor, NativeGrantGroupOptions } from "./governor.js";
type ByteBudget = Pick<Grant, "allocate" | "free">;

/** R6 keeps an uncontended admission synchronous. No buffer exists during this split.
 * If any synchronous part cannot be obtained, return EVERYTHING before the FIFO group wait.
 * This transfers only idle ordinary credit; it never moves a lease or live allocation. */
export function admitWorkingSet(
  governor: MemoryGovernor,
  options: NativeGrantGroupOptions,
): readonly Grant[] | Promise<readonly Grant[]> {
  options.signal?.throwIfAborted();
  if (options.idleCredit !== undefined) return governor.admitGroup(options);
  const grants = options.grants;
  const count = grants.length;
  if (count === 1) {
    const first = grants[0];
    if (first === undefined) return [];
    const minimumBytes = first.minimumBytes;
    if (!Number.isSafeInteger(minimumBytes) || minimumBytes < 0) {
      return governor.admitGroup({ ...options, grants: [{ ...first }] });
    }
    if (options.includesProgress && minimumBytes > governor.capBytes - governor.reserveBytes) {
      return governor.admitGroup({ ...options, grants: [{ ...first }] });
    }
    const grant = governor.tryAdmit(first);
    if (grant === null) return governor.admitGroup({ ...options, grants: [{ ...first }] });
    try {
      options.signal?.throwIfAborted();
    } catch (error) {
      grant.close();
      throw error;
    }
    return [grant];
  }
  let total = 0;
  let invalid = false;
  for (const part of grants) {
    const bytes = part.minimumBytes;
    if (!Number.isSafeInteger(bytes) || bytes < 0) {
      invalid = true;
      break;
    }
    total += bytes;
    if (!Number.isSafeInteger(total)) {
      invalid = true;
      break;
    }
  }
  if (!invalid && count > 1) {
    if (count <= 8) {
      outer: for (let i = 0; i < count; i++) {
        const label = grants[i]?.label;
        for (let j = i + 1; j < count; j++) {
          if (grants[j]?.label === label) {
            invalid = true;
            break outer;
          }
        }
      }
    } else {
      const seen = new Set<string>();
      for (const part of grants) seen.add(part.label);
      if (seen.size !== count) invalid = true;
    }
  }
  if (invalid) {
    return governor.admitGroup({ ...options, grants: grants.map((part) => ({ ...part })) });
  }
  if (options.includesProgress && total > governor.capBytes - governor.reserveBytes) {
    return governor.admitGroup({ ...options, grants: grants.map((part) => ({ ...part })) });
  }
  const whole = governor.tryAdmit({
    label: options.label,
    minimumBytes: total,
    spillable: false,
  });
  if (whole === null) {
    return governor.admitGroup({ ...options, grants: grants.map((part) => ({ ...part })) });
  }
  const installed: Grant[] = [];
  let complete = true;
  try {
    for (const part of grants) {
      // The synchronous total fits ordinary capacity, so its zero-sized parts fit too.
      const grant = governor.tryAdmit({ ...part, minimumBytes: 0 });
      if (grant === null) {
        complete = false;
        break;
      }
      installed.push(grant);
      if (!governor.transferCredit(whole, grant, part.minimumBytes)) {
        complete = false;
        break;
      }
    }
    if (complete && installed.length === count && whole.held === 0) {
      options.signal?.throwIfAborted();
      return installed;
    }
    for (const grant of installed) grant.close();
    whole.close();
    return governor.admitGroup({ ...options, grants: grants.map((part) => ({ ...part })) });
  } catch (error) {
    for (const grant of installed) grant.close();
    throw error;
  } finally {
    whole.close();
  }
}

export class MinimumBudget implements ByteBudget {
  allocated = 0;
  constructor(
    readonly owner: ByteBudget,
    readonly capacity: number,
  ) {}
  allocate(bytes: number): boolean {
    if (!Number.isSafeInteger(bytes) || bytes < 0)
      throw new RangeError("nonnegative byte count required");
    if (this.allocated + bytes > this.capacity || !this.owner.allocate(bytes)) return false;
    this.allocated += bytes;
    return true;
  }
  free(bytes: number): void {
    if (!Number.isSafeInteger(bytes) || bytes < 0 || bytes > this.allocated)
      throw new RangeError("minimum allocation underflow");
    this.owner.free(bytes);
    this.allocated -= bytes;
  }
}

export class WorkingSet {
  private constructor(readonly parts: readonly Grant[]) {}
  static async admit(
    governor: MemoryGovernor,
    sizes: readonly number[],
    signal?: AbortSignal,
  ): Promise<WorkingSet> {
    const grants = await admitWorkingSet(governor, {
      label: "execution/whole-minimum",
      includesProgress: true,
      grants: sizes.map((minimumBytes, index) => ({
        label: `part#${String(index)}`,
        minimumBytes,
        spillable: false,
      })),
      ...(signal ? { signal } : {}),
    });
    return new WorkingSet(grants);
  }
  close(): void {
    for (const grant of this.parts) grant.close();
  }
}
