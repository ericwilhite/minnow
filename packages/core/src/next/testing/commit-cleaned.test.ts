/**
 * A commit's run is cleaned up only once the commit has ended, its log append included, and a
 * cancel that lands during the append does not change its outcome (the commit had begun). #83
 * round 4 review, P2: an explicit COMMIT's `Run.cleaned` was the placeholder, resolved while its
 * log append was still pending. Law: owner/engine.ts `Run.cleaned` (the run's memory is back) and
 * the commit boundary in the lead's ruling on #83.
 */
import { expect, it, vi } from "vitest";
import type { EngineSession, Run } from "../owner/engine.js";
import { FileStoreSession } from "../storage/file-store.js";
import { setup } from "./live-runtime.test-support.js";

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

for (const explicit of [true, false])
  it(`a cancel during the log append of ${explicit ? "COMMIT" : "an autocommit INSERT"}`, async () => {
    const caller = new AbortController();
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const state = { armed: false, parked: false, cleaned: false };
    let run: Run | null = null;
    const owner = await setup(undefined, (engine) => {
      const open = engine.openSession.bind(engine);
      engine.openSession = (...args: Parameters<typeof open>): EngineSession => {
        const session = open(...args);
        for (const name of ["commit", "run"] as const) {
          const base = (session[name] as (...a: unknown[]) => Run).bind(session);
          (session as unknown as Record<string, (...a: unknown[]) => Run>)[name] = (
            ...a: unknown[]
          ) => {
            const started = base(...a);
            if (state.armed) {
              run = started;
              void started.cleaned.then(() => {
                state.cleaned = true;
              });
            }
            return started;
          };
        }
        return session;
      };
    });
    try {
      const query = (sql: string) => owner.client.query(sql);
      await query("CREATE TABLE t (id INT)");
      if (explicit) {
        await query("BEGIN");
        await query("INSERT INTO t VALUES (1)");
      }
      /* eslint-disable-next-line @typescript-eslint/unbound-method -- applied with its receiver */
      const append = FileStoreSession.prototype.appendLog;
      vi.spyOn(FileStoreSession.prototype, "appendLog").mockImplementation(async function (
        this: FileStoreSession,
        bytes: Uint8Array,
      ) {
        if (state.armed) {
          state.parked = true;
          await gate;
        }
        return append.call(this, bytes);
      });
      state.armed = true;
      let settled: unknown = "pending";
      const result = owner.client
        .query(explicit ? "COMMIT" : "INSERT INTO t VALUES (1)", [], { signal: caller.signal })
        .then(
          () => "committed",
          (error: unknown) => error,
        )
        .then((value) => {
          settled = value;
        });
      for (let i = 0; i < 20_000 && !state.parked; i++) await turn();
      expect(state.parked, "the log append is held").toBe(true);
      expect((run as Run | null)?.reachedCommit, "the commit began").toBe(true);
      caller.abort(new Error("cancel during the log append"));
      for (let i = 0; i < 100; i++) await turn();
      expect(settled, "the outcome waits for the commit").toBe("pending");
      expect(state.cleaned, "cleaned waits for the append").toBe(false);
      release();
      await result;
      expect(settled, "the commit's outcome").toBe("committed");
      await (run as Run | null)?.cleaned;
      state.armed = false;
      vi.restoreAllMocks();
      await owner.changeOwner();
      expect((await query("SELECT * FROM t")).rows(), "the row after reopen").toEqual([[1]]);
    } finally {
      release();
      vi.restoreAllMocks();
      await owner.close();
    }
    expect(owner.h.governor.usedBytes).toBe(0);
  });
