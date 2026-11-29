/**
 * Shared by the `servableNow` queue suites (servable-queue.test.ts, its generated twin): an owner
 * lending its holdings to a statement, with its own work queued as holder growth.
 */
import type { Governor, Grant, HolderChain } from "./governor.js";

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
 * work will return (that work is finite).
 */
export class Owner {
  readonly grants: Grant[] = [];
  readonly #running = new Set<readonly Grant[]>();
  readonly chain: HolderChain;
  /** Jobs queued or running: with `idleRelease`, the owner releases everything at none. */
  #pending = 0;
  constructor(
    readonly governor: Governor,
    readonly floor = 0,
    /** An owner whose holdings no statement keeps (no turn lent): once idle, its reclaim and
     * spill return what it holds, as the real writer's do. */
    readonly idleRelease = false,
  ) {
    this.chain = governor.openHolderChain("writer", "writer");
  }
  async account(label: string, bytes: number): Promise<Grant> {
    const grant = await take(this.governor, label, bytes);
    this.grants.push(grant);
    return grant;
  }
  get lent() {
    return {
      grants: this.grants,
      retained: () => {
        let kept = 0;
        for (const grant of this.grants)
          kept += [...this.#running].some((returns) => returns.includes(grant))
            ? Math.min(grant.held, this.floor)
            : grant.held;
        return kept;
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
    } = {},
  ): Promise<string> {
    const returns = options.returns ?? [];
    this.#pending += 1;
    const settled = () => {
      this.#pending -= 1;
      if (this.idleRelease && this.#pending === 0)
        for (const grant of this.grants) if (grant.loaned === 0) grant.close();
    };
    return this.governor
      .admitGroup({
        label,
        grants: [{ label, minimumBytes: bytes, spillable: false }],
        holdsCredit: this.chain,
        ...(options.progress === true ? { includesProgress: true } : {}),
        // What it holds while it waits: its accounts, except what the owner's running work will
        // return (the owner reports per-work release; that work is finite).
        returns: () =>
          returns
            .filter((grant) => ![...this.#running].some((running) => running.includes(grant)))
            .map((grant) => ({ grant, bytes: this.returnable(grant) })),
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
            if (this.floor === 0 && grant.loaned === 0) grant.close();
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
    return Math.max(0, grant.held - Math.max(this.floor, grant.loaned));
  }
  close(): void {
    for (const grant of this.grants) grant.close();
    this.chain.close();
  }
}
