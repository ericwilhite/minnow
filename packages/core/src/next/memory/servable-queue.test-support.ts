/**
 * Shared by the `servableNow` queue suites (servable-queue.test.ts, its generated twin): an owner
 * lending its holdings to a statement, with its own work queued as holder growth.
 */
import type { Governor, Grant, HolderChain, WaitingHoldings } from "./governor.js";

export const take = (governor: Governor, label: string, bytes: number, spillable = false) =>
  governor.admit({ label, minimumBytes: bytes, spillable });

/** A refusal as a test reads it: its SQLSTATE when it has one, else its message. */
export const failure = (error: unknown): string =>
  (error as { sqlState?: string }).sqlState ??
  (error instanceof Error ? error.message : String(error));

/** Resolves "pending" after the turns a drain and its settlements take. */
export const turn = () =>
  new Promise<"pending">((resolve) =>
    setImmediate(() => {
      resolve("pending");
    }),
  );

/**
 * An owner lending its holdings to a statement (a writer whose turn the statement holds), with its
 * own work queued as holder growth. A job, once served, runs and finishes at once: it closes its
 * growth and returns what the owner's grants it names hold above `floor` (the first job to finish
 * returns a shared one; with no floor it closes them), as the real writer keeps its floors. What it
 * keeps for the statement (`retained`) is every open grant of its, except what served, unfinished
 * work will return (that work is finite), beyond its registered lifetime holding and a waiting
 * statement's pin, both inside its first grant (as the real writer's `writerHoldings`): one figure,
 * named by its queued jobs too (`owner`). Its first grant never goes below them.
 */
export class Owner {
  readonly grants: Grant[] = [];
  readonly #running = new Set<readonly Grant[]>();
  readonly chain: HolderChain;
  /** Jobs queued or running: with `idleRelease`, the owner releases everything at none. */
  #pending = 0;
  readonly #unregister: (() => void) | null;
  constructor(
    readonly governor: Governor,
    readonly floor = 0,
    /** An owner whose holdings no statement keeps (no turn lent): once idle, its reclaim and
     * spill return what it holds, as the real writer's do. */
    readonly idleRelease = false,
    /** Its registered lifetime holding (`registerPermanent`), inside its first grant. */
    readonly lifetime = 0,
    /** The waiting statements' pins inside its first grant (rows kept for their snapshots). */
    pinned = 0,
  ) {
    this.#pinned = pinned;
    this.chain = governor.openHolderChain("writer", "writer");
    this.#unregister =
      lifetime > 0 ? governor.registerPermanent(() => lifetime, "owner lifetime") : null;
  }
  /** The pins inside its first grant: a statement holder's goes once it leaves (`job`'s `pin`). */
  #pinned: number;
  get pinned(): number {
    return this.#pinned;
  }
  /** What its first grant keeps whatever its work does: the lifetime holding and the pins. */
  #keep(grant: Grant): number {
    return grant === this.grants[0] ? this.lifetime + this.#pinned : 0;
  }
  async account(label: string, bytes: number): Promise<Grant> {
    const grant = await take(this.governor, label, bytes);
    this.grants.push(grant);
    return grant;
  }
  get lent() {
    return {
      grants: this.grants,
      retained: (pinned: number) => {
        let kept = 0;
        for (const grant of this.grants)
          kept += [...this.#running].some((returns) => returns.includes(grant))
            ? Math.min(grant.held, Math.max(this.floor, this.#keep(grant)))
            : grant.held;
        return Math.max(0, kept - this.lifetime - pinned);
      },
    };
  }
  job(
    label: string,
    bytes: number,
    options: {
      readonly progress?: boolean;
      readonly returns?: readonly Grant[];
      readonly signal?: AbortSignal;
      readonly onLeave?: () => void;
      /** false: it names neither its returns nor its owner (credit nobody named). */
      readonly named?: boolean;
      /** A statement step's report instead (`holdings`): it keeps what it grows and returns
       * nothing of the owner's accounts; the owner's holdings are lent to its statement. */
      readonly holdings?: () => WaitingHoldings;
      /** Its statement's pin inside the first grant: retired once it leaves (its statement goes
       * on and closes its snapshot, or ends). */
      readonly pin?: number;
    } = {},
  ): Promise<string> {
    const returns = options.returns ?? [];
    this.#pending += 1;
    const settled = () => {
      this.#pinned -= options.pin ?? 0;
      this.#pending -= 1;
      if (this.idleRelease && this.#pending === 0)
        for (const grant of this.grants)
          if (grant.loaned !== 0 || !this.governor.isOpen(grant)) continue;
          else if (this.#keep(grant) === 0) grant.close();
          else if (grant.held > this.#keep(grant)) grant.release(grant.held - this.#keep(grant));
    };
    return this.governor
      .admitGroup({
        label,
        grants: [{ label, minimumBytes: bytes, spillable: false }],
        holdsCredit: this.chain,
        ...(options.progress === true ? { includesProgress: true } : {}),
        // What it holds while it waits: its accounts, except what the owner's running work will
        // return (the owner reports per-work release; that work is finite); and its owner, by the
        // one figure a statement holding the turn counts it by.
        ...(options.named === false
          ? { nameless: true as const }
          : options.holdings !== undefined
            ? { holdings: options.holdings }
            : {
                owner: this.lent,
                returns: () =>
                  returns
                    .filter(
                      (grant) => ![...this.#running].some((running) => running.includes(grant)),
                    )
                    .map((grant) => ({ grant, bytes: this.returnable(grant) })),
              }),
        ...(options.signal === undefined ? {} : { signal: options.signal }),
        onLeave: () => {
          // Served (not withdrawn): its work runs from now on.
          if (options.signal?.aborted !== true) this.#running.add(returns);
          options.onLeave?.();
        },
      })
      .then(
        (grants) => {
          for (const grant of grants) grant.close();
          for (const grant of returns)
            if (this.floor === 0 && grant.loaned === 0 && this.#keep(grant) === 0) grant.close();
            else if (this.governor.isOpen(grant) && this.returnable(grant) > 0)
              grant.release(this.returnable(grant));
          this.#running.delete(returns);
          settled();
          return "served";
        },
        (error: unknown) => {
          // Served but cancelled before it ran (the governor returned its growth): its work never
          // runs, so what it names stays held. The owner's holdings changed: wake the queue, as
          // an owner does when its work ends.
          if (this.#running.delete(returns))
            this.grants.find((grant) => this.governor.isOpen(grant))?.release(0);
          settled();
          return error instanceof Error ? error.message : String(error);
        },
      );
  }
  /** What a finished job returns of `grant`: what it holds above the floor and any loan. */
  returnable(grant: Grant): number {
    if (!this.governor.isOpen(grant)) return 0;
    return Math.max(0, grant.held - Math.max(this.floor, grant.loaned, this.#keep(grant)));
  }
  close(): void {
    for (const grant of this.grants) grant.close();
    this.#unregister?.();
    this.chain.close();
  }
}
