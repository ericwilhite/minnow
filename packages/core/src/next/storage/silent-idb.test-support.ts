/**
 * fake-indexeddb whose transactions stop answering, or answer late, when a test says so: what
 * WebKit does to every transaction of a browser session now and then.
 *
 * A silenced transaction gets no event. While it is held, transactions whose scope overlaps it wait
 * behind it, as on the platform. Held before its next request it can be aborted, which shows only
 * once storage answers again; held as it commits it cannot (`InvalidStateError`), and is stored then.
 */
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { openIndexedDb, type IdbDatabaseLike } from "./idb-like.js";

// idb-like.ts builds key ranges with the global, as in a browser.
(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

/** What one step of a transaction does: goes on, never answers, or answers after so many ms. */
export type Answer = "now" | "never" | number;
export interface Step {
  readonly mode: IDBTransactionMode;
  /** Its stores other than `meta`, joined by `+`; `meta` when it uses no other. */
  readonly stores: string;
  /** Its last step: the commit. */
  readonly commits: boolean;
}

interface FakeTransaction extends IDBTransaction {
  _start(): void;
  _started: boolean;
  _state: string;
  readonly _requests: ReadonlyArray<{ readonly request: IDBRequest }>;
}

export class SilentIdb {
  readonly #factory = new IDBFactory();
  readonly #held = new Set<() => void>();
  /** Asked for each step of each transaction. */
  answer: (step: Step) => Answer = () => "now";
  /** The transactions held now or before. */
  readonly silenced: Step[] = [];

  /** Every held transaction goes on (an aborted one ends so), and later ones answer at once. */
  recover(): void {
    this.answer = () => "now";
    for (const goOn of [...this.#held]) goOn();
  }

  readonly factory = {
    open: (name: string, version?: number) => {
      const request = this.#factory.open(name, version);
      request.addEventListener("success", () => {
        this.#watch(request.result);
      });
      return request;
    },
    deleteDatabase: (name: string) => this.#factory.deleteDatabase(name),
  } as unknown as IDBFactory;

  open(name: string): Promise<IdbDatabaseLike> {
    return openIndexedDb(this.factory, name);
  }

  #watch(native: IDBDatabase): void {
    const transaction = native.transaction.bind(native);
    native.transaction = (...args: Parameters<IDBDatabase["transaction"]>) => {
      const tx = transaction(...args) as FakeTransaction;
      const start = tx._start.bind(tx);
      const abort = tx.abort.bind(tx);
      const stores =
        Array.from(tx.objectStoreNames)
          .filter((store) => store !== "meta")
          .join("+") || "meta";
      tx._start = () => {
        if (tx._state === "finished") {
          start();
          return;
        }
        const commits = tx._requests.every(({ request }) => request.readyState === "done");
        const step: Step = { mode: tx.mode, stores, commits };
        const answer = this.answer(step);
        if (answer === "now") {
          start();
          return;
        }
        tx._started = true;
        let aborted = false;
        const goOn = () => {
          if (!this.#held.delete(goOn)) return;
          tx.abort = abort;
          if (aborted) abort();
          else start();
        };
        this.#held.add(goOn);
        if (answer !== "never") {
          setTimeout(goOn, answer);
          return;
        }
        this.silenced.push(step);
        tx.abort = () => {
          if (commits) throw new DOMException("The transaction is committing", "InvalidStateError");
          aborted = true;
        };
      };
      return tx;
    };
  }
}
