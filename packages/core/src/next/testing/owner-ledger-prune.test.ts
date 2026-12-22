/**
 * The owner prunes its request ledger (format/ledger.ts "Durability and bounds"): every page load
 * is a new client, so without pruning the ledger, and the root's checkpoint of it, grow with every
 * client ever seen. Law: a client with no outcome, no end marker and no request for a window is
 * forgotten; an end marker lives two windows, and its client with it. The owner prunes on each
 * hello (owner/server.ts `claimGeneration`), so a stream of one-shot clients stays bounded.
 */
import { expect, it } from "vitest";
import { CLIENT_RETRY_WINDOW_MS } from "../format/ledger.js";
import { harness, raw } from "./owner-harness.js";

const MINUTE = 60_000;

it("forgets one-shot clients once their end markers expire (TLA-ts ledger pruning)", async () => {
  let clock = Date.now();
  const h = harness({ now: () => clock });
  const pages = 3 * (CLIENT_RETRY_WINDOW_MS / MINUTE);
  const clients = () => h.writePath.ledger.checkpoint().map((entry) => entry.clientId);
  for (let page = 0; page < pages; page++) {
    const id = page.toString(16).padStart(32, "0");
    const peer = raw(h.server, id);
    peer.deliver(peer.statement(1, "SELECT 1", [], { sentAtMs: clock }));
    expect((await peer.reply(1)).t).toBe("done");
    peer.deliver({ t: "bye" }); // the tab closes: its session ends, leaving an end marker
    // Kept: every client whose end marker is at most two windows old, so its retries are
    // still answered `sessionLost`. Forgotten: everyone before.
    const oldestKept = Math.max(0, page - (2 * CLIENT_RETRY_WINDOW_MS) / MINUTE);
    const current = clients();
    expect(current).toContain(id);
    expect(current).toContain(oldestKept.toString(16).padStart(32, "0"));
    if (oldestKept > 0)
      expect(current).not.toContain((oldestKept - 1).toString(16).padStart(32, "0"));
    expect(current.length).toBeLessThanOrEqual((2 * CLIENT_RETRY_WINDOW_MS) / MINUTE + 2);
    clock += MINUTE;
  }
});
