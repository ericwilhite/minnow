/**
 * Generated histories of `KeyHistory` beside a model of the owner's stream.
 *
 * Law: docs, changing keys, "Hear about changes": a listener is told each change once and in commit
 * order, from when it began, also when another tab takes over. "Live queries": a result lists the
 * changes since the last one. Only changes that expired before they were sent may be missing.
 *
 * Limits: the owner is a model of the contract in protocol.ts (`KeyChangesOpenRequest`); the real one
 * is in testing/mutable-keys-*.test.ts. A stream that fails and is asked for again is not generated.
 */
import { afterAll, expect, it } from "vitest";
import { createReach, KEY_HISTORY_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { KeyChangeRun, KeyVector } from "../access/key-changes.js";
import type { KeyChange } from "./api.js";
import { KeyHistory } from "./key-history.js";
import type { LiveAccount } from "./live-account.js";

const reach = createReach("next-key-history", KEY_HISTORY_REACH);
afterAll(() => {
  reach.assertReached();
});

/** So a page keeps three parts at most. */
const PART_BYTES = 80 * 1024;

interface Stream {
  after: number | undefined;
  /** What it has sent; null until it is open. */
  sent: number | null;
}
interface Query {
  /** `keysThrough` of its last result; null before the first. */
  at: number | null;
  /** A result that came, which its page has not looked at. */
  next: number | null;
  /** It waits for the changes of a result. */
  busy: boolean;
  generation: number;
}
interface Told {
  /** The last change it knows of; null until it began. */
  at: number | null;
  readonly stop: () => void;
}

class World {
  /** The changes that are stored, by ordinal - 1. Each has a `from` of its own. */
  readonly log: number[] = [];
  /** Changes up to here are no longer stored. */
  expired = 0;
  stream: Stream | null = null;
  generation = 0;
  readonly failures: unknown[] = [];
  readonly queries = new Set<Query>();
  readonly listeners = new Set<Told>();
  readonly account = {
    used: 0,
    free: (bytes: number) => {
      this.account.used -= bytes;
    },
  };
  #lastId = 0;
  /** The last list that a result asked for, and whether commits were lost since. */
  #read: { readonly at: number; readonly through: number; lost: boolean } | null = null;
  /** What the streams of this generation sent, at most: a result can show no more. */
  shown = 0;
  readonly history = new KeyHistory({
    account: this.account as unknown as LiveAccount,
    liveMemoryBytes: 2 ** 40,
    open: () => {
      this.open();
    },
    close: () => {
      this.stream = null;
    },
    connected: () => true,
    lives: () => [...this.queries].map(({ at }) => at ?? 0),
    lower: (ordinal) => {
      for (const query of this.queries)
        if (query.at !== null) query.at = Math.min(query.at, ordinal);
    },
  });

  open(): void {
    const after = this.history.opens(this.generation);
    if (after !== undefined && [...this.listeners].some(({ at }) => at !== null && at > after))
      reach.reach("a stream starts again behind a listener");
    this.stream = { after, sent: null };
  }
  commit(changes: number): void {
    for (let n = 0; n < changes; n++) this.log.push(++this.#lastId);
  }
  /** `changes` in order, none told twice; only expired ones may be missing. */
  check(changes: readonly KeyChange[], from: number, through: number | null): number {
    let at = from;
    for (const { from: id } of changes) {
      const ordinal = this.log.indexOf(id as number) + 1;
      expect(ordinal, "in commit order, and once").toBeGreaterThan(at);
      if (ordinal > at + 1) expect(ordinal - 1, "left out").toBeLessThanOrEqual(this.expired);
      at = ordinal;
    }
    if (through === null) return at;
    expect(at, "more than the result shows").toBeLessThanOrEqual(through);
    if (at < through) expect(through, "left out at the end").toBeLessThanOrEqual(this.expired);
    return through;
  }
  /** One message of the stream. False: it has nothing to send. */
  async send(most: number): Promise<boolean> {
    const { stream } = this;
    if (stream === null) return false;
    if (stream.sent === null) {
      const { after } = stream;
      const end = this.log.length;
      const sent = after === undefined ? end : Math.min(Math.max(after, this.expired), end);
      if (after !== undefined && sent > after) reach.reach("changes expire before they are sent");
      stream.sent = sent;
      this.shown = Math.max(this.shown, sent);
      for (const listener of this.listeners)
        if (listener.at === null && after === undefined) listener.at = sent;
      this.history.opened(sent);
      await Promise.resolve(); // What a page does then comes before the next message.
      return true;
    }
    const from = stream.sent;
    const through = Math.min(this.log.length, from + most);
    if (through === from) return false;
    const vector = (add: number): KeyVector => ({
      data: {
        layout: "f64",
        values: Float64Array.from(this.log.slice(from, through), (id) => id + add),
      },
      validity: null,
      form: "flat",
      length: through - from,
    });
    const run: KeyChangeRun = {
      tableId: 1,
      table: "t",
      columns: [{ name: "id", type: { kind: "float64" } }],
      ordinals: Float64Array.from({ length: through - from }, (_, n) => from + n + 1),
      count: through - from,
      from: [vector(0)],
      to: [vector(0.5)],
      bytes: PART_BYTES * 4,
    };
    stream.sent = through;
    this.shown = Math.max(this.shown, through);
    this.history.part({ t: "keyChanges", seq: 1, through, gap: false, runs: [run] });
    return true;
  }
  /** A new owner, which may not have the last commits. */
  async takeOver(lost: number): Promise<void> {
    const length = this.log.length - lost;
    this.log.length = length;
    this.expired = Math.min(this.expired, length);
    this.shown = 0;
    this.generation++;
    if (lost > 0 && this.#read !== null) this.#read.lost = true;
    for (const query of this.queries) query.next = null;
    for (const listener of this.listeners)
      if (listener.at !== null) listener.at = Math.min(listener.at, length);
    if (this.stream === null) return;
    this.open();
    // Once others wrote as much as was lost, the page cannot see that anything was.
    if (lost > 0) await this.send(1);
  }
  listen(): void {
    const listener = { at: null as number | null, stop: (): void => undefined };
    if (this.listeners.size > 0) reach.reach("a listener joins others");
    this.listeners.add(listener);
    void this.history
      .listen(
        (changes) => {
          expect(listener.at, "told before it began").not.toBeNull();
          listener.at = this.check(changes, listener.at ?? 0, null);
        },
        (error) => this.failures.push(error),
        undefined,
      )
      .then((stop) => (listener.stop = stop));
  }
  /** The page takes the last result that came for `query`. */
  async install(query: Query): Promise<void> {
    const { at, next: through } = query;
    if (through === null || query.busy) return;
    query.next = null;
    if (at === null || query.generation !== this.generation) {
      // The first result of a connection lists the changes since the last one of the old one too.
      query.generation = this.generation;
      if (at === null) {
        query.at = through;
        return;
      }
    }
    const { generation } = query;
    const current = () => generation === this.generation && this.queries.has(query);
    query.busy = true;
    if (this.#read?.lost === true && this.#read.at === at && this.#read.through === through)
      reach.reach("a result shows new changes in the place of lost ones");
    this.#read = { at, through, lost: false };
    const told = this.history.between(at, through, current);
    if (told instanceof Promise)
      reach.reach(
        (this.stream?.sent ?? 0) < through
          ? "a result waits for changes that did not arrive yet"
          : "a live query needs changes that the page no longer has",
      );
    const { changes } = await told;
    query.busy = false;
    if (current()) query.at = this.check(changes, at, through);
  }
}

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

for (const seed of seedsFor("next-key-history", [6101, 6102, 6103, 6104]))
  it(`tells each change once, in order (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const below = (n: number) => Math.floor(random() * n);
    const one = <T>(from: ReadonlySet<T>): T | undefined => [...from][below(from.size)];
    for (let history = 0; history < 100; history++) {
      reach.beginHistory();
      const world = new World();
      const { failures } = world;
      const install = (query: Query) =>
        void world.install(query).catch((error: unknown) => failures.push(error));
      world.commit(below(4));
      for (let step = 0; step < 120; step++) {
        const query = one(world.queries);
        const kind = below(100);
        if (kind < 25) world.commit(1 + below(4));
        else if (kind < 60) await world.send(1 + below(4));
        else if (kind < 70) {
          if (query !== undefined && world.shown >= (query.at ?? 0)) query.next = world.shown;
        } else if (kind < 82) {
          if (query !== undefined) install(query);
        } else if (kind < 87) {
          if (world.queries.size < 3) {
            world.queries.add({ at: null, next: null, busy: false, generation: world.generation });
            if (world.stream === null) world.open();
          }
        } else if (kind < 90) {
          if (query !== undefined) {
            world.queries.delete(query);
            world.history.settle();
          }
        } else if (kind < 93) {
          if (world.listeners.size < 3) world.listen();
        } else if (kind < 95) {
          const listener = one(world.listeners);
          if (listener !== undefined && listener.at !== null) {
            world.listeners.delete(listener);
            listener.stop();
          }
        } else if (kind < 98) {
          const lost = below(2) === 0 ? 0 : Math.min(world.log.length, below(4));
          reach.reach(lost === 0 ? "a new owner" : "the last commits are lost");
          await world.takeOver(lost);
        } else if (kind === 98) {
          // A change that a result just showed is lost, and another one takes its place.
          const show = async () => {
            world.commit(1);
            while (await world.send(4));
            for (const each of world.queries) {
              each.next = world.shown;
              install(each);
            }
            await turn();
          };
          await show();
          await world.takeOver(1);
          await show();
        } else world.expired = Math.max(world.expired, world.log.length - below(6));
        if (below(3) > 0) await turn();
        expect(failures).toEqual([]);
      }
      const drain = async () => {
        do await turn();
        while (await world.send(4));
      };
      await drain();
      for (const query of world.queries) {
        query.next = world.log.length;
        install(query);
      }
      await drain();
      expect(failures).toEqual([]);
      for (const { at } of [...world.listeners, ...world.queries])
        if (at !== world.log.length)
          expect(world.log.length, "never told").toBeLessThanOrEqual(world.expired);
      world.queries.clear();
      world.history.close(new Error("closed"));
      expect(world.account.used, "memory given back").toBe(0);
    }
  });
