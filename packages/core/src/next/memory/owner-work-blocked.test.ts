/**
 * `ownerWorkBlocked`: whether a statement that waits for its owner's work waits for good.
 *
 * Law (README.md "Waiting for the caller"): a statement may wait for a flush only while that
 * flush can still get its memory. When it can only come from what the statement itself keeps, the
 * answer is the statement's 53200; when anything else can still give it, there is none.
 */
import { expect, it } from "vitest";
import { Governor, type WaitingHoldings } from "./governor.js";

const MIB = 1024 * 1024;
const CAP = 40 * MIB;

async function setup(ownBytes: number, otherBytes: number) {
  const governor = new Governor(CAP);
  const chain = governor.openHolderChain("writer", "writer");
  const usable = CAP - governor.reserveBytes;
  const admit = (label: string, minimumBytes: number) =>
    governor.admit({ label, minimumBytes, spillable: false });
  const own = await admit("own", ownBytes);
  const other = await admit("other", otherBytes);
  const holdings = (): WaitingHoldings => ({ grants: [own] });
  const blocked = () => governor.ownerWorkBlocked(chain, holdings());
  /** Background growth of the owner's, as a flush asks for its metadata. */
  const flush = (bytes: number) => {
    const state = { served: false, done: Promise.resolve() };
    state.done = governor
      .admitGroup({
        label: "write metadata",
        grants: [{ label: "write metadata", minimumBytes: bytes, spillable: false }],
        holdsCredit: chain,
        owner: { grants: [], retained: () => 0 },
        returns: () => [],
      })
      .then((grants) => {
        state.served = true;
        for (const grant of grants) grant.close();
      });
    return state;
  };
  return { governor, usable, flush, own, other, blocked };
}
const settled = () => new Promise<void>((resolve) => setTimeout(resolve, 0));

it("refuses the statement whose own memory is all a flush could grow into", async () => {
  const { governor, usable, flush, own, other, blocked } = await setup(30 * MIB, MIB);
  expect(blocked()).toBeNull(); // nothing of the owner's waits
  const growth = flush(usable - 30 * MIB + 1);
  await settled();
  expect(blocked()).toMatchObject({ name: "MemoryAdmissionError", sqlState: "53200" });
  // Asking changes nothing: the growth is served once the statement gives its memory back.
  expect(growth.served).toBe(false);
  own.close();
  other.close();
  await growth.done;
  expect(blocked()).toBeNull();
  expect(governor.usedBytes).toBe(0);
});

it("waits while the flush fits beside it once the rest is given back", async () => {
  const { governor, usable, flush, own, other, blocked } = await setup(30 * MIB, MIB);
  const growth = flush(usable - 30 * MIB);
  await settled();
  expect(growth.served).toBe(false);
  expect(blocked()).toBeNull();
  other.close();
  await growth.done;
  own.close();
  expect(governor.usedBytes).toBe(0);
});

it("waits while another statement's memory would do", async () => {
  const { governor, usable, flush, own, other, blocked } = await setup(8 * MIB, 20 * MIB);
  const growth = flush(usable - 8 * MIB - MIB);
  await settled();
  expect(growth.served).toBe(false);
  expect(blocked()).toBeNull();
  other.close();
  await growth.done;
  own.close();
  expect(governor.usedBytes).toBe(0);
});

it("does not judge another owner's work", async () => {
  const { governor, usable, flush, own, other } = await setup(30 * MIB, MIB);
  const growth = flush(usable - 30 * MIB + 1);
  await settled();
  const elsewhere = new Governor(CAP).openHolderChain("writer", "writer");
  expect(governor.ownerWorkBlocked(elsewhere, { grants: [own] })).toBeNull();
  own.close();
  other.close();
  await growth.done;
  expect(governor.usedBytes).toBe(0);
});
