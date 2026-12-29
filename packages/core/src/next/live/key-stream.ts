/**
 * One connection's stream of key changes (access/key-changes.ts): every rekey and merge of every
 * table, read from the stored forwards, so it is complete for a statement of any size. Live results
 * carry no key changes of their own. They name the last one their snapshot shows, and are sent after
 * the stream has sent it (live/runtime.ts `#execute`).
 *
 * The page acknowledges each part. Past `STREAM_WINDOW_BYTES` unacknowledged, the stream waits, and
 * the live results of its connection with it (`waits`).
 */
import type { MaybePromise } from "../access/key-index.js";
import {
  keyChangeBytes,
  type KeyChangeOptions,
  type KeyChangePage,
  type KeyChangeRun,
} from "../access/key-changes.js";
import { ownedController } from "../signals.js";
import { StoreQuotaError } from "../storage-errors.js";
import { LIVE_UNACKED_DROP_MS } from "./constants.js";

/** Recorded key changes at one committed state. */
export interface KeyChangeView {
  last(): MaybePromise<number>;
  after(ordinal: number, options?: KeyChangeOptions): Promise<KeyChangePage>;
  release(): void;
}

export interface KeyChangePart {
  /** Every change up to here was sent, but those of a gap. */
  readonly through: number;
  /** Changes before `through` have expired and are not sent. */
  readonly gap: boolean;
  readonly runs: readonly KeyChangeRun[];
}

/** What the stream needs of the live runtime. */
export interface KeyStreamHost {
  /** Reads of the newest commit that is stored. */
  view(): KeyChangeView;
  /** Resolves when every commit made so far is stored; null when they are. */
  stored(): Promise<void> | null;
  /** Counts memory of parts on their way; false when there is none now. */
  charge(bytes: number): boolean;
  free(bytes: number): void;
  /** Reads began: they hold a snapshot until `run` settles, also after `close`. */
  started(run: Promise<void>): void;
  /** The stream no longer waits. */
  resumed(): void;
  ended(): void;
}

export interface KeyStreamPeer {
  /** The stream goes on after `through`; a larger one than asked for says that changes are gone. */
  opened(through: number): void;
  send(part: KeyChangePart): void;
  failed(error: unknown): void;
  /** The page did not acknowledge for `LIVE_UNACKED_DROP_MS`. */
  dropped(): void;
}

interface SentPart {
  readonly through: number;
  readonly bytes: number;
  readonly at: number;
}

interface Sender {
  readonly ordinal: number;
  readonly resolve: (sent: boolean) => void;
}

export const STREAM_PART_BYTES = 256 * 1024;
export const STREAM_WINDOW_BYTES = 1024 * 1024;

export class KeyStream {
  readonly #host: KeyStreamHost;
  readonly #peer: KeyStreamPeer;
  readonly #abort = ownedController();
  /** The last change sent; null until opened. */
  #through: number | null = null;
  #after: number | null;
  readonly #sent: SentPart[] = [];
  #unacknowledged = 0;
  readonly #senders: Sender[] = [];
  #running = false;
  #again = false;
  #waits = false;
  #closed = false;

  constructor(host: KeyStreamHost, peer: KeyStreamPeer, after: number | null) {
    this.#host = host;
    this.#peer = peer;
    this.#after = after;
  }

  /** Changes are left that the page, or memory, has no room for now. */
  get waits(): boolean {
    return this.#waits && !this.#closed;
  }

  /** A commit may have recorded changes, or room came back. */
  poke(): void {
    if (this.#closed) return;
    this.#again = true;
    if (this.#running) return;
    this.#running = true;
    const run = this.#run().finally(() => {
      this.#running = false;
      // A commit may have come after the last look.
      if (this.#again && !this.#closed) this.poke();
      else this.#answer(true);
    });
    this.#host.started(run);
  }

  /**
   * True once everything up to `ordinal` is sent, or the stream has ended; false when it waits. It
   * does not wait for later changes: a query keeps its memory meanwhile.
   */
  sent(ordinal: number): Promise<boolean> {
    if (this.#closed || (this.#through ?? -1) >= ordinal) return Promise.resolve(true);
    return new Promise((resolve) => {
      this.#senders.push({ ordinal, resolve });
      this.poke();
    });
  }
  /** Answers `sent`: all of them where the stream stops. */
  #answer(stops: boolean): void {
    const through = this.#closed ? Infinity : (this.#through ?? -1);
    for (const sender of this.#senders.splice(0))
      if (sender.ordinal <= through) sender.resolve(true);
      else if (stops) sender.resolve(!this.waits);
      else this.#senders.push(sender);
  }

  acknowledge(through: number): void {
    let freed = 0;
    while ((this.#sent[0]?.through ?? Infinity) <= through) freed += this.#sent.shift()?.bytes ?? 0;
    if (freed === 0) return;
    this.#unacknowledged -= freed;
    this.#host.free(freed);
    if (this.#waits) this.poke();
  }

  /** From the runtime's poll. */
  poll(now: number): void {
    if (now - (this.#sent[0]?.at ?? Infinity) >= LIVE_UNACKED_DROP_MS) {
      this.close();
      this.#peer.dropped();
    } else if (this.#waits) this.poke();
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#abort.abort();
    this.#host.free(this.#unacknowledged);
    this.#unacknowledged = this.#sent.length = 0;
    this.#answer(true);
    this.#host.ended();
  }

  async #run(): Promise<void> {
    try {
      while (this.#again && !this.#isClosed()) {
        this.#again = false;
        // Before the view: it does not show a commit that is not stored yet, and nobody pokes again
        // for that one. Full storage refuses it: what does exist stays readable.
        await this.#host.stored()?.catch((error: unknown) => {
          if (!(error instanceof StoreQuotaError)) throw error;
        });
        if (this.#isClosed()) return;
        const view = this.#host.view();
        try {
          await this.#send(view);
        } finally {
          view.release();
        }
      }
    } catch (error) {
      if (this.#isClosed()) return;
      this.close();
      this.#peer.failed(error);
    }
  }

  #isClosed(): boolean {
    return this.#closed;
  }

  async #send(view: KeyChangeView): Promise<void> {
    if (this.#through === null) {
      const last = await view.last();
      if (this.#isClosed()) return;
      const after = this.#after ?? last;
      // Its changes may be gone: the page that says so also says where the stream goes on.
      const page = after < last ? await view.after(after, { maxBytes: 1 }) : null;
      if (this.#isClosed()) return;
      this.#through = page?.gap === true ? page.through : Math.min(after, last);
      this.#after = null;
      this.#peer.opened(this.#through);
    }
    const waited = this.#waits;
    for (let more = true; more;) {
      if (this.#unacknowledged >= STREAM_WINDOW_BYTES) {
        this.#waits = true;
        this.#answer(true);
        return;
      }
      const page = await view.after(this.#through, {
        maxBytes: STREAM_PART_BYTES,
        signal: this.#abort.signal,
      });
      if (this.#isClosed()) return;
      if (page.through === this.#through) break;
      const bytes = 512 + keyChangeBytes(page.runs);
      if (!this.#host.charge(bytes)) {
        this.#waits = true;
        this.#answer(true);
        return;
      }
      ({ more } = page);
      this.#through = page.through;
      this.#unacknowledged += bytes;
      this.#sent.push({ through: page.through, bytes, at: performance.now() });
      this.#peer.send({ through: page.through, gap: page.gap, runs: page.runs });
      this.#answer(false);
    }
    this.#waits = false;
    if (waited) this.#host.resumed();
  }
}
