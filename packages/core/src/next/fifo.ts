/**
 * A first-in, first-out queue that takes its oldest entry in constant time, however long it is.
 * `Array.shift()` moves every entry behind it. A taken entry is not kept.
 */
export class Fifo<T extends object> {
  #entries: Array<T | undefined> = [];
  /** Entries before this one were taken. */
  #head = 0;

  get size(): number {
    return this.#entries.length - this.#head;
  }

  push(entry: T): void {
    this.#entries.push(entry);
  }

  /** The oldest entry, left in the queue. */
  peek(): T | undefined {
    return this.#entries[this.#head];
  }

  take(): T | undefined {
    const entry = this.#entries[this.#head];
    if (entry === undefined) return undefined;
    this.#entries[this.#head++] = undefined;
    // Dropping the taken half costs each entry one move at most.
    if (this.#head * 2 >= this.#entries.length) {
      this.#entries.splice(0, this.#head);
      this.#head = 0;
    }
    return entry;
  }

  /** Takes every entry, oldest first. */
  takeAll(): T[] {
    const entries = [...this];
    this.#entries = [];
    this.#head = 0;
    return entries;
  }

  *[Symbol.iterator](): IterableIterator<T> {
    for (let i = this.#head; i < this.#entries.length; i++) {
      const entry = this.#entries[i];
      if (entry !== undefined) yield entry;
    }
  }
}
