/** What `KeyStream.sent` promises, with commits and memory at the worst moments. */
import { describe, expect, it } from "vitest";
import { KeyStream, type KeyChangeView } from "./key-stream.js";

/** A store with changes 1 to `last`, read one at a time, and a page that takes each part. */
function stream(after = 0) {
  const store = { last: after, room: true, reads: 0, onRead: (): void => undefined };
  const sent: number[] = [];
  const view = (): KeyChangeView => {
    const { last } = store;
    return {
      lsn: 1,
      last: () => last,
      after: async (ordinal) => {
        store.reads++;
        store.onRead();
        await Promise.resolve();
        const through = Math.min(last, ordinal + 1);
        return { through, more: through < last, gap: false, runs: [] };
      },
      release: () => undefined,
    };
  };
  const keys = new KeyStream(
    {
      view,
      durable: () => null,
      charge: () => store.room,
      free: () => undefined,
      started: () => undefined,
      resumed: () => undefined,
      ended: () => undefined,
    },
    {
      opened: () => undefined,
      send: ({ through }) => {
        sent.push(through);
        keys.acknowledge(through);
      },
      failed: (error) => {
        throw error;
      },
      dropped: () => undefined,
    },
    after,
  );
  const commit = () => {
    store.last++;
    keys.poke();
  };
  return { keys, store, sent, commit };
}

describe("KeyStream.sent", () => {
  it("does not wait for the changes of later commits", async () => {
    const { keys, store, sent, commit } = stream();
    commit();
    // A commit during every read: the stream itself always has more to send.
    store.onRead = () => {
      if (store.reads < 1_000) commit();
    };
    expect(await keys.sent(1)).toBe(true);
    expect(store.reads).toBeLessThan(10);
    expect(sent[0]).toBe(1);
    keys.close();
  });

  it("says that a change is sent only when it is, whenever its commit comes", async () => {
    for (let ticks = 0; ticks < 40; ticks++) {
      const { keys, sent, commit } = stream();
      commit();
      for (let tick = 0; tick < ticks; tick++) await Promise.resolve();
      commit();
      expect(await keys.sent(2), `after ${String(ticks)} microtasks`).toBe(true);
      expect(sent, `after ${String(ticks)} microtasks`).toEqual([1, 2]);
      keys.close();
    }
  });

  it("is false while there is no room, and true once the stream went on or ended", async () => {
    const { keys, store, sent, commit } = stream();
    store.room = false;
    commit();
    expect(await keys.sent(1)).toBe(false);
    expect(keys.waits).toBe(true);
    store.room = true;
    expect(await keys.sent(1)).toBe(true);
    expect([keys.waits, sent]).toEqual([false, [1]]);
    store.room = false;
    const answer = keys.sent(2);
    keys.close();
    expect(await answer).toBe(true);
  });
});
