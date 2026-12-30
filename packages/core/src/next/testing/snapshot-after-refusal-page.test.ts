/**
 * A snapshot transfer started right after a refused import, in an in-page database.
 *
 * The law is that of `snapshot-after-refusal.test.ts`, which runs over a real port: the next
 * transfer is a new one, so it is answered for its own bytes and never with
 * `MINNOW_SNAPSHOT_HANDLE`. In a page the owner's answer and its reset usually arrive together, so
 * the caller almost never gets between them. Here the reset is held back until the next transfer
 * was sent on the ending connection, which is then resent on the next one.
 */
import { afterEach, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import type { ServerPort } from "../owner/server.js";
import { MemoryBackend } from "../storage/memory-store.js";

/** Hold back the next reset; then what the owner posted from it on, and what the client sent. */
let armed = false;
let held: Array<() => void> | null = null;
let sentBeforeReset: string[] = [];

vi.mock(import("../owner/local-channel.js"), async (original) => {
  const real = await original();
  return {
    ...real,
    createLocalChannel: () => {
      const channel = real.createLocalChannel();
      const { port1: client, port2 } = channel;
      const owner = port2 as unknown as ServerPort & { close(): void };
      const post = owner.postMessage.bind(owner),
        close = owner.close.bind(owner),
        send = client.postMessage.bind(client);
      let mine: Array<() => void> | null = null;
      owner.postMessage = (message, transfer) => {
        if (armed && (message as { t: string }).t === "connectionReset") {
          armed = false;
          mine = held = [];
        }
        if (mine === null || held !== mine) post(message, transfer);
        else
          mine.push(() => {
            post(message, transfer);
          });
      };
      owner.close = () => {
        if (mine === null || held !== mine) close();
        else mine.push(close);
      };
      client.postMessage = (message, transfer) => {
        send(message, transfer);
        if (mine === null || held !== mine) return;
        const { op } = message as { op?: string };
        if (op === undefined) return;
        sentBeforeReset.push(op);
        held = null;
        for (const step of mine) step();
      };
      return channel;
    },
  };
});

afterEach(() => {
  armed = false;
  held = null;
  sentBeforeReset = [];
});

const outcome = (work: Promise<unknown>): Promise<unknown> =>
  work.then(
    () => "ok",
    (error: unknown) => (error as { code?: string }).code ?? error,
  );

it.each([
  ["a damaged import", "snapshotImportOpen", "MINNOW_SNAPSHOT_FORMAT"],
  ["an import", "snapshotImportOpen", "ok"],
  ["an export", "snapshotExportOpen", "ok"],
] as const)("answers %s sent before the reset for its own bytes", async (next, op, answer) => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE kept (id INT PRIMARY KEY)");
  await db.execute("INSERT INTO kept VALUES (1), (2)");
  const good = await db.exportSnapshot();
  const bad = good.slice();
  bad[64] = (bad[64] ?? 0) ^ 0xff;
  armed = true;
  expect(await outcome(db.importSnapshot(bad))).toBe("MINNOW_SNAPSHOT_FORMAT");
  const transfer =
    next === "an export"
      ? db.exportSnapshot()
      : db.importSnapshot(next === "an import" ? good : bad);
  expect(await outcome(transfer)).toBe(answer);
  expect(sentBeforeReset[0]).toBe(op);
  if (next !== "an import")
    expect((await db.query("SELECT id FROM kept ORDER BY id")).rows()).toEqual([
      { id: 1 },
      { id: 2 },
    ]);
  await db.close();
});
