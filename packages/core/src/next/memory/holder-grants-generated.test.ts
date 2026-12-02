/**
 * Generated holder queues with three owners, three to five statement holders, identity pins and a
 * withdrawal, against an exact oracle (#71 r7 review, the reviewer's extended-orders scenario as a
 * seeded property). Holders may share their outer statement's grant: it stays held until the last
 * holder keeping it is served. The grant may also be named in other roles (#71 r8 review P2): one
 * owner may list it in its accounts (its figure counts it), and a holder may name it in `returns`,
 * giving none of it back, and the waiting reader may keep it too (the #77 r3 review's
 * F-shared-account: a statement's own grant an owner lists). Each grant counts once, by identity,
 * whatever role names it.
 *
 * Law (GOVERNOR-WAIT-POLICY points 5–6, memory/README.md "Admission order (R*)", "Knots"): a
 * statement is refused 53200 only when no safety order could serve it once everything finite is
 * released. So when the FIFO order finishes nothing is refused or left waiting, and once the finite
 * holder goes the reader is served or refused, never left waiting (R*'s liveness). (#71's law
 * is the exact FIFO bound, `exactBound`, checked there; R*'s safety order is work-conserving, so
 * its bound may be higher, a holder that cannot fit is passed by, or lower.)
 *
 * The owner that lists the grant places its figure by account (`LentHoldings.retainedIn`: the
 * outer statement's grant whole, its own account beyond the pins), as the contract requires of an
 * owner whose grant another role keeps (lead ruling 2026-12-01; #71 r10 and r11 reviews: a figure
 * alone cannot say whether it lies in that grant). So the bound is exact here too.
 *
 * The oracle, physical and independent of the governor: each owner's account keeps two regions
 * whole while a holder of that owner is live, else the regions its space's live pins keep (the
 * reader's pin lies in owner 1's space); the outer statement's grant (3) stays while a live holder
 * names it: keeps it, names it in `returns`, or lends the owner that lists it; the reader keeps
 * its own grant (3).
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, HOLDER_GRANTS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor, type Grant, type LentHoldings, type PinSet, type PinSpace } from "./governor.js";

const M = 2 ** 20;
const ORDINARY = 17.5;
const OWNERS = [0, 1, 2] as const;

interface MaskSet extends PinSet {
  readonly mask: number;
}
/** An owner's two regions as a pin space: a union keeps each region once. */
class Regions implements PinSpace {
  union(sets: readonly PinSet[]): number {
    let mask = 0;
    for (const set of sets) mask |= (set as MaskSet).mask;
    return ((mask & 1) + ((mask >> 1) & 1)) * M;
  }
}

interface Holder {
  readonly owner: number;
  /** The owner whose space its pin lies in, and the regions it keeps (bits 0 and 1). */
  readonly space: number;
  readonly mask: number;
  readonly ask: number;
  /** It keeps its outer statement's grant (shared with every other holder that does). */
  readonly shared: boolean;
  /** It names the outer statement's grant in `returns`, giving none of it back. */
  readonly returns: boolean;
}
interface History {
  readonly holders: readonly Holder[];
  readonly withdrawn: number;
  /** The owner that also lists the outer statement's grant in its accounts, or none. */
  readonly commonOwner: number | null;
  /** The waiting reader keeps the outer statement's grant too: it stays for the whole history. */
  readonly readerKeeps: boolean;
}

const history: fc.Arbitrary<History> = fc
  .array(
    fc.record({
      owner: fc.integer({ min: 0, max: 2 }),
      space: fc.integer({ min: 0, max: 2 }),
      mask: fc.integer({ min: 0, max: 3 }),
      ask: fc.integer({ min: 1, max: 12 }),
      shared: fc.boolean(),
      returns: fc.boolean(),
    }),
    { minLength: 3, maxLength: 5 },
  )
  .chain((holders) =>
    fc.record({
      holders: fc.constant(holders),
      withdrawn: fc.integer({ min: 0, max: holders.length - 1 }),
      commonOwner: fc.constantFrom<number | null>(null, 0, 1, 2),
      readerKeeps: fc.boolean(),
    }),
  );

/**
 * Whether the outer statement's grant stays while `live` holders are live: a holder that names a
 * grant, in any role, holds it until it is served (memory/README.md "Execution admission": a grant
 * a holder names is free whole once the last queued holder holding it is served).
 */
const commonKept = (h: History, live: readonly Holder[]): boolean =>
  h.readerKeeps ||
  live.some((holder) => holder.shared || holder.returns || holder.owner === h.commonOwner);

/** The holders at `ids`, in that order. */
const at = (h: History, ids: readonly number[]): Holder[] =>
  ids.flatMap((i) => {
    const holder = h.holders[i];
    return holder === undefined ? [] : [holder];
  });

/** An owner's regions held while `live` holders are live (the reader's pin lies in owner 1's). */
function regions(o: number, live: readonly Holder[], reader: boolean): number {
  if (live.some((holder) => holder.owner === o)) return 2;
  let mask = reader && o === 1 ? 1 : 0;
  for (const holder of live) if (holder.space === o) mask |= holder.mask;
  return (mask & 1) + ((mask >> 1) & 1);
}

/** What the live holders (and the reader, with `reader`) hold, in MiB (the oracle). */
function held(h: History, live: readonly Holder[], reader: boolean): number {
  let total = 0;
  for (const o of OWNERS) total += regions(o, live, reader);
  if (commonKept(h, live)) total += 3;
  return total + (reader ? 3 : 0);
}

/** A waiter's exact bound behind the live holders, FIFO (MiB; 0 when one cannot fit beside it):
 * the reader's with `reader`, else a statement keeping nothing. */
function exactBound(h: History, ids: readonly number[], reader = true): number {
  const live = at(h, ids);
  for (const [n, holder] of live.entries())
    if (holder.ask + held(h, live.slice(n), reader) > ORDINARY) return 0;
  return ORDINARY - held(h, [], reader);
}

/** The owner that lists the outer statement's grant counts it while another role keeps it. */
const overlaps = (h: History): boolean =>
  h.commonOwner !== null &&
  (h.readerKeeps ||
    h.holders.some(
      (holder) => holder.shared || (holder.returns && holder.owner !== h.commonOwner),
    ));

const turns = async () => {
  for (let i = 0; i < 5; i++) await new Promise<void>((resolve) => setImmediate(resolve));
};

for (const seed of seedsFor("next-holder-grants", [0x71c1, 0x71c2]))
  it(`bounds a reader behind shared and disjoint holder grants exactly (${String(seed)})`, async () => {
    const reach = createReach("holder grants", HOLDER_GRANTS_REACH);
    await fc.assert(
      fc.asyncProperty(history, async (h) => {
        const all = h.holders.map((_, i) => i);
        // Every holder can queue without its own refusal (it is judged as a holder too). The
        // reader may still be unable to finish behind them: its bound is then at most 0.
        fc.pre(exactBound(h, all, false) > 0);
        reach.beginHistory();
        const context = JSON.stringify(h);
        const g = new Governor(20 * M);
        const take = (label: string, n: number) =>
          g.admit({ label, minimumBytes: n * M, spillable: false });
        const accounts = await Promise.all(OWNERS.map((o) => take(`owner ${String(o)}`, 2)));
        const spaces = OWNERS.map(() => new Regions());
        const spaceOf = (o: number): Regions => spaces[o] ?? new Regions();
        const common = await take("outer statement", 3);
        // The owner that lists the outer statement's grant counts it in its figure too.
        const owners: LentHoldings[] = accounts.map((grant, o) =>
          o === h.commonOwner
            ? {
                grants: [grant, common],
                pins: spaceOf(o),
                retained: (p) => Math.max(0, grant.held - p) + common.held,
                // Placed: the outer statement's grant whole, its own account beyond the pins.
                retainedIn: (g: Grant, p: number) =>
                  g === common ? common.held : g === grant ? Math.max(0, grant.held - p) : 0,
              }
            : { grants: [grant], pins: spaceOf(o), retained: (p) => Math.max(0, grant.held - p) },
        );
        const ownerOf = (o: number): LentHoldings => {
          const owner = owners[o];
          if (owner === undefined) throw new Error(`no owner ${String(o)}`);
          return owner;
        };
        const readerGrant = await take("reader", 3);
        const finite = await take("finite", ORDINARY - g.usedBytes / M);
        const chains = OWNERS.map((o) =>
          g.openHolderChain(`chain ${String(o)}`, o === 0 ? "writer" : "owner"),
        );
        const chainOf = (o: number) => {
          const chain = chains[o];
          if (chain === undefined) throw new Error(`no chain ${String(o)}`);
          return chain;
        };
        const stops = all.map(() => new AbortController());
        const outcomes: string[] = [];
        const live = new Set(all);
        const finish = (i: number) => {
          live.delete(i);
          const still = at(h, [...live]);
          for (const o of OWNERS) {
            const target = regions(o, still, true) * M;
            const grant = accounts[o];
            if (grant !== undefined && grant.held > target) grant.release(grant.held - target);
          }
          if (!commonKept(h, still)) common.close();
        };
        const jobs = h.holders.map((holder, i) =>
          g
            .admitGroup({
              label: `H${String(i)}`,
              grants: [{ label: `H${String(i)}`, minimumBytes: holder.ask * M, spillable: false }],
              holdsCredit: chainOf(holder.owner),
              signal: stops[i]?.signal ?? new AbortController().signal,
              holdings: () => ({
                grants: holder.shared ? [common] : [],
                lent: ownerOf(holder.owner),
                pins: () => ({ space: spaceOf(holder.space), mask: holder.mask }) as MaskSet,
              }),
              // Names the outer statement's grant and gives none of it back.
              ...(holder.returns ? { returns: () => [{ grant: common, bytes: 0 }] } : {}),
            })
            .then(
              (grants) => {
                for (const grant of grants) grant.close();
                outcomes[i] = "served";
                finish(i);
              },
              (error: unknown) => {
                outcomes[i] = (error as { sqlState?: string }).sqlState ?? (error as Error).message;
                finish(i);
              },
            ),
        );
        const reader = {
          grants: h.readerKeeps ? [readerGrant, common] : [readerGrant],
          pins: () => ({ space: spaceOf(1), mask: 1 }) as MaskSet,
        };
        await turns();
        // R*: the bound is the safety order's, not FIFO's (header); it never throws.
        expect(Number.isFinite(g.servableNow(reader)), `${context}: a bound`).toBe(true);
        stops[h.withdrawn]?.abort(new Error("withdrawn"));
        await turns();
        const left = all.filter((i) => i !== h.withdrawn);
        const stop = new AbortController();
        let result = "pending";
        const read = g
          .admit({
            label: "R",
            minimumBytes: M,
            spillable: false,
            signal: stop.signal,
            holdings: () => reader,
          })
          .then(
            (grant) => {
              grant.close();
              result = "served";
            },
            (error: unknown) => {
              result = (error as { sqlState?: string }).sqlState ?? (error as Error).message;
            },
          );
        finite.close();
        await turns();
        const feasible = exactBound(h, left) > 0;
        // R*'s liveness for the reader: it keeps only its own grant, and nothing finite stays in
        // its way once the finite holder has gone, so it is served or refused, never left
        // waiting. (A holder may still wait: for the reader's grant, which the reader holds as a
        // finite holder once it has been served.)
        expect(result, `${context}: the reader settles`).not.toBe("pending");
        // Placed by account (the contract), an owner's figure over a grant another role keeps is
        // exact: where FIFO finishes, the reader and every holder are served, overlap or not.
        if (feasible) {
          expect(result, `${context}: the reader, FIFO finishing`).toBe("served");
          expect(
            left.map((i) => outcomes[i]),
            `${context}: the holders, FIFO finishing`,
          ).toEqual(left.map(() => "served"));
        }
        for (const s of stops) s.abort(new Error("cleanup"));
        stop.abort(new Error("cleanup"));
        await Promise.all([...jobs, read]);
        for (const grant of accounts) grant.close();
        common.close();
        readerGrant.close();
        for (const chain of chains) chain.close();
        expect(g.usedBytes, `${context}: drains to zero`).toBe(0);
        const sharing = h.holders.filter((holder) => holder.shared).length;
        if (sharing >= 2) reach.reach("a statement grant two queued holders keep");
        if (sharing >= 2 && at(h, left).some((holder) => holder.shared))
          reach.reach("a shared grant kept after a holder keeping it is withdrawn or served");
        if (h.holders.some((holder) => holder.space !== holder.owner && holder.mask > 0))
          reach.reach("a holder's pin in another owner's space");
        if (feasible) reach.reach("the FIFO order finishes after a withdrawal");
        if (h.commonOwner !== null && h.holders.some((holder) => holder.shared))
          reach.reach(
            "the outer statement's grant in an owner's accounts while a statement keeps it",
          );
        if (
          h.holders.some((holder) => holder.returns) &&
          h.holders.some((holder) => holder.shared && !holder.returns)
        )
          reach.reach("a holder returns none of a grant another holder keeps");
        if (h.readerKeeps && h.commonOwner !== null)
          reach.reach("the waiting statement's own grant in an owner's accounts");
        if (overlaps(h))
          reach.reach("a figure placed by account over a grant kept elsewhere, exact");
      }),
      { seed, numRuns: 400 },
    );
    reach.assertReached();
  }, 300_000);
