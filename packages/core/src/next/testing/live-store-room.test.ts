/**
 * Live queries of one page beside its limit.
 *
 * Law: extensions/live-queries.mdx, "How many fit". `MemoryAdmissionError.overCap` says whether
 * waiting can help. A result that is shown stays when the next one has no room, and follows once
 * there is some; a first result says after five seconds why it still loads, and loads as soon as
 * another live query makes room, without a commit or a `refresh()`.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { LIVE_ERROR_SCRATCH_BYTES } from "../live/constants.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { ProtocolClient, type ClientLiveOptions, type ClientResult } from "../owner/client.js";
import { liveResultBytes, type LiveResultBytes } from "../owner/live-bytes.js";
import { LiveStore } from "../owner/live-store.js";
import { guardTurns } from "./live-spin.test-support.js";
import { SUMMARY, encodeRows, encodedColumn } from "./live-encoded-rows.test.fixture.js";
import { NO_KEYS } from "./live-runtime.test-support.js";

/** One live query as its owner sees it. */
interface Subscribed {
  options: ClientLiveOptions;
  open: boolean;
  /** Sends the newest result again: a new subscription begins with it. */
  again: (() => void) | null;
}
class ReplayClient extends ProtocolClient {
  readonly subscribed = new Map<string, Subscribed>();
  override subscribeLive(...[sql, , options]: Parameters<ProtocolClient["subscribeLive"]>) {
    const known = this.subscribed.get(sql);
    const one = known ?? { options, open: true, again: null };
    this.subscribed.set(sql, one);
    if (known !== undefined) expect(known.open).toBe(false);
    Object.assign(one, { options, open: true });
    options.onLoading?.();
    one.again?.();
    return { refresh: () => undefined, close: () => void (one.open = false) };
  }
}
/** Long enough for a delivery that waits for nothing. */
const turn = () => vi.advanceTimersByTimeAsync(10);
type Row = Readonly<Record<string, unknown>>;
const COLUMNS = [encodedColumn("id", "int32"), encodedColumn("s", "text")];
/** A result of `count` rows whose row 1 has the value `one`. */
const result = (count: number, one = 5) =>
  ({
    ...encodeRows(
      COLUMNS,
      Array.from({ length: count }, (_, id) => [id, id === 1 ? one : 4 + (id % 90)]),
      // Flat columns in one frame.
      (n) => (n === 2 ? 0 : n - 1),
    ),
    summary: { ...SUMMARY, rowCount: count, lsn: one },
  }) as unknown as ClientResult;

function page(liveMemoryBytes: number) {
  const client = new ReplayClient({ liveMemoryBytes: liveMemoryBytes + LIVE_ERROR_SCRATCH_BYTES });
  const open = (keyed: boolean, memoryBytes?: number, decode?: () => readonly Row[]) => {
    const sql = `q${String(client.subscribed.size)}`;
    const store = new LiveStore<Row>(client, sql, [], {
      ...(decode === undefined ? {} : { decode }),
      ...(keyed ? { key: "id" as never } : {}),
      ...(memoryBytes === undefined ? {} : { memoryBytes }),
    });
    store.subscribe(() => undefined);
    const subscribed = client.subscribed.get(sql);
    if (subscribed === undefined) throw new Error("A store with a listener subscribes");
    let version = 0;
    return {
      store,
      subscribed,
      /** Delivers as the client does: a refusal comes back as the query's error. */
      deliver: (count: number, one?: number, counted: Partial<LiveResultBytes> = {}) => {
        const rows = result(count, one);
        const size = { ...liveResultBytes(rows.columns, rows.frames), ...counted };
        const send = () => {
          const { options } = subscribed;
          const reset = version++ === 0;
          const delivery = { reset, keysThrough: 0, rekeys: [], size, ...NO_KEYS };
          void Promise.resolve(options.onResult(rows, version, 1, delivery)).catch(
            (error: unknown) => options.onError(error as Error),
          );
        };
        subscribed.again = send;
        send();
        return turn();
      },
    };
  };
  return { client, open };
}
const failure = (store: LiveStore<Row>): MemoryAdmissionError => {
  const now = store.getSnapshot();
  if (now.status !== "error") throw new Error(`Expected an error, not ${now.status}`);
  expect(now.error).toBeInstanceOf(MemoryAdmissionError);
  return now.error as MemoryAdmissionError;
};
/** What a store of `count` rows keeps. */
async function size(keyed: boolean, count: number): Promise<number> {
  const { store, deliver } = page(1 << 30).open(keyed);
  await deliver(count);
  const bytes = store.usedBytes;
  await store.close();
  return bytes;
}

beforeEach(() => void vi.useFakeTimers());
afterEach(() => void vi.useRealTimers());

for (const keyed of [true, false]) {
  const name = keyed ? "keyed" : "unkeyed";

  it(`a result that can never fit says so at once (${name})`, async () => {
    const all = await size(keyed, 2000);
    // Every step of a delivery can be the one that is refused.
    for (let share = 0.05; share < 1; share += 0.05) {
      const { open } = page(1 << 30);
      const { store, deliver } = open(keyed, Math.floor(all * share));
      await deliver(2000);
      expect(failure(store).overCap, `${String(share)} of the room`).toBe(true);
      await store.close();
    }
  });

  it(`a size that is no number of bytes ends the query, not the page (${name})`, async () => {
    for (const part of ["frames", "values", "text", "row", "work"] as const)
      for (const bytes of [1000.5, Number.NaN, Infinity, -1e9, 2 ** 60])
        for (const shown of [false, true]) {
          const what = `${part} ${String(bytes)}, ${shown ? "next" : "first"} result`;
          const turns = guardTurns();
          const { client, open } = page(1 << 30);
          const { store, deliver } = open(keyed);
          if (shown) await deliver(20);
          await deliver(20, 7, { [part]: bytes });
          turns.ended();
          expect(failure(store).overCap, what).toBe(true);
          await store.close();
          expect(LiveStore.clientUsedBytes(client), what).toBe(0);
        }
  });

  it(`a change of one row fits wherever the result did (${name})`, async () => {
    const room = Math.floor((await size(keyed, 2000)) * (keyed ? 1.4 : 1.25));
    const { store, deliver } = page(room).open(keyed);
    await deliver(2000);
    const { rows } = store.getSnapshot();
    await deliver(2000, 7);
    const now = store.getSnapshot();
    expect(now.status).toBe("ready");
    expect(now.rows[1]).toMatchObject({ s: "né, a longer text with the number 7" });
    expect(now.rows[2]).toBe(rows[2]);
    await store.close();
  });

  it(`a first result without room loads once another live query closes (${name})`, async () => {
    const all = await size(keyed, 2000);
    const { client, open } = page(Math.floor(all * 1.7));
    const shown = open(keyed),
      late = open(keyed);
    await shown.deliver(2000);
    await late.deliver(2000);
    await vi.advanceTimersByTimeAsync(4_000);
    expect(late.store.getSnapshot().status).toBe("loading");
    await vi.advanceTimersByTimeAsync(2_000);
    const refusal = failure(late.store);
    expect(refusal.overCap).toBe(false);
    expect(refusal.message).toContain("close those you no longer show");
    // The whole delivery, not the step that was refused.
    expect(refusal.bytes).toBeGreaterThan(all / 2);
    expect(refusal.bytes).toBeGreaterThan(refusal.capacity);
    await shown.store.close();
    await turn();
    expect(late.store.getSnapshot()).toMatchObject({ status: "ready" });
    expect(late.store.getSnapshot().rows).toHaveLength(2000);
    await late.store.close();
    expect(LiveStore.clientUsedBytes(client)).toBe(0);
  });

  it(`a first result without room is given back until there is some (${name})`, async () => {
    const all = await size(keyed, 2000);
    const { client, open } = page(Math.floor(all * 3.8));
    const shown = open(keyed);
    await shown.deliver(2000);
    // Another first result, whose rows the application still makes: there may be room after it.
    let made: () => void = () => undefined;
    const slow = open(keyed, undefined, () => {
      return new Promise<readonly Row[]>((resolve) => {
        made = () => resolve([{ id: 1 }]);
      }) as never;
    });
    await slow.deliver(100);
    const late = open(keyed);
    await late.deliver(5000);
    expect(late.subscribed.open).toBe(true);
    made();
    await turn();
    expect(slow.store.getSnapshot().status).toBe("ready");
    // Its owner can use that memory for the queries that are shown.
    expect(late.subscribed.open).toBe(false);
    expect(late.store.getSnapshot().status).toBe("loading");
    await vi.advanceTimersByTimeAsync(6_000);
    expect(failure(late.store).overCap).toBe(false);
    await shown.store.close();
    await slow.store.close();
    await turn();
    expect(late.subscribed.open).toBe(true);
    expect(late.store.getSnapshot().rows).toHaveLength(5000);
    await late.store.close();
    expect(LiveStore.clientUsedBytes(client)).toBe(0);
    expect(vi.getTimerCount()).toBe(0);
  });

  it(`a shown result without room for the next stays and catches up (${name})`, async () => {
    const all = await size(keyed, 2000);
    const { client, open } = page(Math.floor(all * 3.8));
    const [shown, other] = [open(keyed), open(keyed)];
    await shown.deliver(2000);
    await other.deliver(2000);
    const before = shown.store.getSnapshot();
    // A first result waits longer, and has room when `other` closes, but updates go first.
    const third = open(keyed);
    await third.deliver(4000);
    await shown.deliver(3500, 9);
    await vi.advanceTimersByTimeAsync(20_000);
    expect(shown.store.getSnapshot()).toBe(before);
    expect(shown.subscribed.open).toBe(true);
    expect(failure(third.store).overCap).toBe(false);
    await other.store.close();
    await turn();
    expect(shown.store.getSnapshot()).toMatchObject({ status: "ready", version: 9 });
    expect(shown.store.getSnapshot().rows).toHaveLength(3500);
    expect(third.store.getSnapshot().status).toBe("error");
    await shown.store.close();
    await turn();
    expect(third.store.getSnapshot().status).toBe("ready");
    await third.store.close();
    expect(LiveStore.clientUsedBytes(client)).toBe(0);
  });

  it(`a refusal from inside a decoder is reported at once (${name})`, async () => {
    const refusal = new MemoryAdmissionError("another query", 1, 0);
    const { store, deliver } = page(1 << 30).open(keyed, undefined, () => {
      throw refusal;
    });
    await deliver(20);
    expect(failure(store).message).toBe(refusal.message);
    await store.close();
  });

  it(`a waiting live query can be closed (${name})`, async () => {
    const all = await size(keyed, 2000);
    const { client, open } = page(Math.floor(all * 1.7));
    const [shown, late] = [open(keyed), open(keyed)];
    await shown.deliver(2000);
    await late.deliver(2000);
    await vi.advanceTimersByTimeAsync(100);
    await late.store.close();
    await turn();
    await shown.store.close();
    expect(LiveStore.clientUsedBytes(client)).toBe(0);
    expect(vi.getTimerCount()).toBe(0);
  });
}
