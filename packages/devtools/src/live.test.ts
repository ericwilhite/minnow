import { describe, expect, it, vi } from "vitest";
import { createFollower, type LiveTarget } from "./live.js";

describe("createFollower", () => {
  it("opens no live set when follow runs after destroy", () => {
    const liveQueries = vi.fn(() => ({
      subscribe: vi.fn(async () => ({ close: vi.fn() })),
      close: vi.fn(),
    }));
    const follower = createFollower({ liveQueries } as unknown as LiveTarget);
    follower.destroy();
    follower.follow("SELECT 1", vi.fn(), vi.fn());
    expect(liveQueries).not.toHaveBeenCalled();
  });

  it("closes a subscription that resolves after destroy", async () => {
    const close = vi.fn();
    let resolve!: (subscription: { close(): void }) => void;
    const subscribe = vi.fn(
      () =>
        new Promise<{ close(): void }>((r) => {
          resolve = r;
        }),
    );
    const setClose = vi.fn();
    const follower = createFollower({
      liveQueries: () => ({ subscribe, close: setClose }),
    } as unknown as LiveTarget);
    follower.follow("SELECT 1", vi.fn(), vi.fn());
    follower.destroy();
    resolve({ close });
    await Promise.resolve();
    await Promise.resolve();
    expect(close).toHaveBeenCalled();
    expect(setClose).toHaveBeenCalled();
  });
});
