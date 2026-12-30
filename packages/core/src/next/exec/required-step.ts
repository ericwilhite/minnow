/** Room for a step a statement cannot go on without, taken as growth when its reservation lacks it. */
import type { Grant, Loan } from "../memory/governor.js";
import { ReservedGrant } from "./admission.js";
import { allocatableFree } from "./row-expr-host.js";
import { throwExpressionAdmissionError, type QueryRuntime } from "./run.js";

/**
 * Reclaims or borrows room for a required single-row expression step, or throws a classified
 * `MemoryAdmissionError` via `throwExpressionAdmissionError`.
 */
export async function growRequiredStep(
  runtime: QueryRuntime,
  grant: Grant,
  label: string,
  bytes: number,
  options: { readonly allowBoundedExtra?: boolean; readonly allowProgress?: boolean } = {},
): Promise<Loan | null> {
  const allowBoundedExtra = options.allowBoundedExtra ?? false;
  const allowProgress = options.allowProgress ?? true;
  const ownNeed = grant.allocated + bytes;
  if (allowBoundedExtra && grant instanceof ReservedGrant && grant.bounded) {
    const extraLoan = await runtime.growRequiredExtra(grant, bytes, runtime.signal);
    if (extraLoan !== null) return extraLoan;
  } else {
    await runtime.reclaimForRequiredStep(grant, bytes, runtime.signal);
  }
  const afterFree = allocatableFree(grant);
  if (afterFree >= bytes) return null;
  const borrowBytes = Math.max(0, bytes - afterFree);
  if (allowProgress) {
    const borrowCap =
      grant instanceof ReservedGrant
        ? (grant.progress?.capacity ?? 0)
        : (grant.lendable ?? runtime.governor.reserveBytes);
    if (
      (allowBoundedExtra || !(grant instanceof ReservedGrant && grant.bounded)) &&
      borrowBytes > 0 &&
      borrowBytes <= borrowCap &&
      grant.loaned === 0 &&
      runtime.governor.usedBytes + borrowBytes <= runtime.governor.capBytes
    ) {
      return await grant.borrow(borrowBytes, runtime.signal);
    }
    const loan = await runtime.borrowForRequiredStep(grant, bytes, runtime.signal);
    if (loan !== null) return loan;
  }
  if (await runtime.waitForRequiredStep(grant, bytes)) {
    if (!(grant instanceof ReservedGrant && grant.bounded)) return null;
    const waited = await runtime.growRequiredExtra(grant, bytes, runtime.signal);
    if (waited !== null) return waited;
  }
  throwExpressionAdmissionError(
    runtime,
    grant,
    label,
    bytes,
    ownNeed,
    borrowBytes,
    allowBoundedExtra,
    0,
    allowProgress,
  );
}
