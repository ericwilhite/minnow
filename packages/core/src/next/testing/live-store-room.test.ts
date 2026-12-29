/**
 * Live queries of one page beside its limit.
 *
 * Law: extensions/live-queries.mdx, "How many fit". `MemoryAdmissionError.overCap` says whether
 * waiting can help. A result that is shown stays when the next one has no room, and follows once
 * there is some. After five seconds without room a query says so, beside the rows it has, and goes
 * on as soon as another live query makes room, without a commit or a `refresh()`.
 */
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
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
/** A result of `count` rows whose row 1 has the value `one`, and so many from the first on. */
const result = (count: number, one = 5, changed = 2) =>
  ({
    ...encodeRows(
      COLUMNS,
      Array.from({ length: count }, (_, id) => [id, id > 0 && id < changed ? one : 4 + (id % 90)]),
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
      deliver: (
        count: number,
        one?: number,
        counted: Partial<LiveResultBytes> = {},
        changed?: number,
      ) => {
        const rows = result(count, one, changed);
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

  it(`live queries that show nothing take no more room than they keep (${name})`, async () => {
    const all = await size(keyed, 2000);
    const loads = async (liveMemoryBytes: number, others: number) => {
      const { client, open } = page(liveMemoryBytes);
      const idle = Array.from({ length: others }, () => open(keyed).store);
      const kept = LiveStore.clientUsedBytes(client);
      const { store, deliver } = open(keyed);
      await deliver(2000);
      const { status } = store.getSnapshot();
      for (const one of [...idle, store]) await one.close();
      return { status, kept };
    };
    const { kept } = await loads(1 << 30, 12);
    let tight = 0;
    // From a page where it does not fit at all to one with room for its next result too.
    for (let room = 1; room < 3; room += 0.02) {
      const bytes = Math.floor(all * room);
      const alone = await loads(bytes, 0),
        beside = await loads(bytes + kept, 12);
      if (alone.status === "ready") {
        expect(beside.status, `${room.toFixed(2)} of its size`).toBe("ready");
        if (room < 2) tight++;
      }
    }
    expect(tight).toBeGreaterThan(5);
  });

  it(`a large first result waits for one that is still being made (${name})`, async () => {
    const all = await size(keyed, 2000);
    let waited = 0;
    for (let room = 2; room < 4; room += 0.1) {
      const { open } = page(Math.floor(all * room));
      let made: () => void = () => undefined;
      const slow = open(
        keyed,
        undefined,
        () =>
          new Promise<readonly Row[]>((resolve) => {
            made = () => resolve([{ id: 1, s: "one" }]);
          }) as never,
      );
      await slow.deliver(600);
      const large = open(keyed);
      await large.deliver(2000);
      const early = large.store.getSnapshot().status;
      made();
      await turn();
      expect(slow.store.getSnapshot().status).toBe("ready");
      // The room for its next result was missing for as long as the other took more than it keeps.
      waited += Number(early === "loading" && large.store.getSnapshot().status === "ready");
      await large.store.close();
      await slow.store.close();
    }
    expect(waited).toBeGreaterThan(1);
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
    const { client, open } = page(Math.floor(all * 4.4));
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
    // It would fit, but not beside the next result of the one that is shown.
    await shown.deliver(2000, 7, {}, 2000);
    expect(shown.store.getSnapshot()).toMatchObject({ status: "ready", version: 7 });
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
    await shown.deliver(3700, 9);
    await vi.advanceTimersByTimeAsync(4_000);
    expect(shown.store.getSnapshot()).toBe(before);
    await vi.advanceTimersByTimeAsync(16_000);
    // It is known to be out of date, and says so.
    expect(failure(shown.store).overCap).toBe(false);
    expect(shown.store.getSnapshot().rows).toBe(before.rows);
    expect(shown.subscribed.open).toBe(true);
    expect(failure(third.store).overCap).toBe(false);
    await other.store.close();
    await turn();
    expect(shown.store.getSnapshot()).toMatchObject({ status: "ready", version: 9 });
    expect(shown.store.getSnapshot().rows).toHaveLength(3700);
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

const reach = createReach("live queries that fill a page", [
  "every row of every query changes",
  "a page too full to say what changed",
  "an update that says what changed",
  "a first result without room beside those shown",
  "a small result while a larger one would be refused",
]);
afterAll(() => reach.assertReached());

for (const keyed of [true, false])
  for (const seed of seedsFor(
    `next-live-store-room-${keyed ? "keyed" : "unkeyed"}`,
    Array.from({ length: 12 }, (_, at) => 0x2b001 + at),
  ))
    it(`what a page shows follows every commit (${keyed ? "keyed" : "unkeyed"}, seed ${String(seed)})`, async () => {
      reach.beginHistory();
      const random = mulberry32(seed);
      const int = (n: number) => Math.floor(random() * n);
      const largest = 512 << int(4);
      const all = await size(keyed, largest);
      const { client, open } = page(Math.ceil(all * (3.5 + 6 * random())));
      const shown: Array<{ rows: number; one: ReturnType<typeof open> }> = [];
      const first = async (rows: number) => {
        const one = open(keyed);
        await one.deliver(rows);
        const { status } = one.store.getSnapshot();
        if (status === "ready") shown.push({ rows, one });
        else await one.store.close();
        return status === "ready";
      };
      // As many as there is room for, the largest first.
      expect(await first(largest)).toBe(true);
      while (await first(largest - int(largest / 2)));
      reach.reach("a first result without room beside those shown");
      // Small ones have room all the same.
      const before = LiveStore.clientUsedBytes(client);
      while (LiveStore.clientUsedBytes(client) < before + all * 0.2) {
        expect(await first(2 + int(16))).toBe(true);
        reach.reach("a small result while a larger one would be refused");
      }
      for (let commit = 6; commit < 14; commit++) {
        const share = random() < 0.6 ? 1 : random();
        if (share === 1) reach.reach("every row of every query changes");
        const rowsBefore = shown.map(({ one }) => [...one.store.getSnapshot().rows]);
        const changed = shown.map(({ rows }) => Math.max(2, Math.ceil(rows * share)));
        await Promise.all(
          shown.map(({ rows, one }, at) => one.deliver(rows, commit, {}, changed[at])),
        );
        await turn();
        for (const [at, { one }] of shown.entries()) {
          const now = one.store.getSnapshot();
          if (now.status !== "ready")
            throw new Error(`${now.status} after commit ${String(commit)}`);
          expect(now.version).toBe(commit);
          for (const [id, row] of now.rows.entries())
            if (id > 0 && id < (changed[at] ?? 0)) expect(row.s).toContain(String(commit));
          if (!keyed) continue;
          if (now.reset) {
            reach.reach("a page too full to say what changed");
            expect(now.changes).toEqual([]);
            expect(now.patch).toEqual({ type: "reset", rows: now.rows });
          } else {
            reach.reach("an update that says what changed");
            expect(now.rows[0]).toBe(rowsBefore[at]?.[0]);
            const told = now.changes?.map((change) =>
              change.type === "update" ? change.index : -1,
            );
            expect(told).toEqual(
              now.rows.flatMap((row, index) => (row === rowsBefore[at]?.[index] ? [] : [index])),
            );
          }
        }
      }
      for (const { one } of shown) await one.store.close();
      expect(LiveStore.clientUsedBytes(client)).toBe(0);
    });
