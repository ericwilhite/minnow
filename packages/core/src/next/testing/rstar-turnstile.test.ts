/**
 * The writer turnstile on the real write path (`WritePath.begin`, `Governor.turnstile`): once
 * `WRITER_TURN_LIMIT` writer turns have completed while the same new admission waited, a new
 * writer waits before the writer turn, holding nothing, instead of joining the queue for it.
 *
 * Law (memory/README.md "Admission order (R*)", council R*, adopted 2026-11-24): bounded fairness.
 * A queued new admission is not starved by continuous writers; a writer at the turnstile holds
 * nothing, so nothing waits on it; when the writer goes idle and the admission still cannot be
 * served, another batch of turns goes.
 */
import { expect, it } from "vitest";
import { Governor, WRITER_TURN_LIMIT, type Grant } from "../memory/governor.js";
import { Harness } from "../write/test-support.js";
import { sqlWorld } from "./sql-world.test-support.js";

const MiB = 1 << 20;

const turn = () =>
  new Promise<"pending">((resolve) =>
    setImmediate(() => {
      resolve("pending");
    }),
  );

it("holds a new writer at the turnstile after the turn limit, then opens another batch", async () => {
  const governor = new Governor(64 * MiB);
  const h = new Harness("strict", "memory");
  Object.defineProperty(h, "governor", { value: governor });
  const path = await h.open();
  let blocker: Grant | null = null;
  try {
    const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
    blocker = governor.tryAdmit({ label: "blocker", minimumBytes: free - MiB, spillable: false });
    if (blocker === null || blocker.held < 4 * MiB) throw new Error("blocker");
    // B waits for the blocker: it does not need the writer's credit.
    const b = governor
      .admitGroup({
        label: "B asks",
        // As much as the blocker holds: it fits only once the blocker releases, whatever the
        // writers' own activity returns.
        grants: [{ label: "B asks", minimumBytes: blocker.held, spillable: false }],
      })
      .then((grants) => {
        for (const grant of grants) grant.close();
        return "served";
      });
    // Pipelined writers: each ends with the next already queued for the turn.
    const first = await path.begin();
    const queued = [path.begin(), path.begin()];
    for (let k = 0; k < WRITER_TURN_LIMIT; k++) {
      const holder = k === 0 ? first : await queued[k - 1];
      if (holder === undefined) throw new Error("writer");
      holder.rollback();
    }
    const last = await queued[WRITER_TURN_LIMIT - 1];
    if (last === undefined) throw new Error("writer");
    // The limit is reached while B waits: a new writer stops before the turn, holding nothing.
    const late = path.begin();
    let began = false;
    void late.then(() => {
      began = true;
    });
    let bServed = false;
    void b.then(() => {
      bServed = true;
    });
    await turn();
    expect(bServed, "B still waits").toBe(false);
    expect(began).toBe(false);
    expect(governor.turnstileWaiters, "it waits at the turnstile, not for the turn").toBe(1);
    // The last writer ends with none queued: idle. B still waits (for the blocker), so writer
    // turns are not what it waits for: another batch goes.
    last.rollback();
    (await late).rollback();
    expect(began).toBe(true);
    blocker.close();
    blocker = null;
    expect(await b).toBe("served");
  } finally {
    blocker?.close();
    await h.close();
  }
  expect(governor.usedBytes).toBe(0);
});

it("reports a cancelled begin's turn end, so the turnstile sees the writer idle (#77 review)", async () => {
  // The third writer ends with a fourth queued (not idle); the fourth is cancelled as its begin
  // resumes with the turn. Its begin reports that turn's end: the writer is idle, so a new
  // writer is not left at a closed turnstile while B waits for a holder that is not the writer's.
  const governor = new Governor(64 * MiB);
  const h = new Harness("strict", "memory");
  Object.defineProperty(h, "governor", { value: governor });
  const path = await h.open();
  let blocker: Grant | null = null;
  try {
    const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
    blocker = governor.tryAdmit({ label: "blocker", minimumBytes: free - MiB, spillable: false });
    if (blocker === null) throw new Error("no blocker");
    const b = governor
      .admitGroup({
        label: "B asks",
        grants: [{ label: "B asks", minimumBytes: blocker.held, spillable: false }],
      })
      .then((grants) => {
        for (const grant of grants) grant.close();
        return "served";
      });
    const first = await path.begin();
    const second = path.begin();
    const third = path.begin();
    const stop = new AbortController();
    const fourth = path.begin({ signal: stop.signal }).then(
      () => "began",
      () => "aborted",
    );
    first.rollback();
    (await second).rollback();
    const t3 = await third;
    t3.rollback();
    stop.abort(new Error("client went away"));
    expect(await fourth).toBe("aborted");
    expect(path.waitingWriters).toBe(0);
    await turn();
    const late = path.begin();
    const state = { began: false };
    void late.then(() => {
      state.began = true;
    });
    for (let k = 0; k < 20 && !state.began; k++) await turn();
    expect(state.began, "the writer is idle: the turnstile opens").toBe(true);
    expect(governor.turnstileWaiters).toBe(0);
    blocker.close();
    blocker = null;
    expect(await b).toBe("served");
    (await late).rollback();
  } finally {
    blocker?.close();
    await h.close();
  }
}, 60_000);

it("lets a writer that keeps credit past a closed turnstile (#77 review)", async () => {
  // ROLLBACK TO restoring a read-write transaction begins while it holds its read pin
  // (`BeginOptions.holdsCredit`): a waiting request may need that pin's credit, so the writer does
  // not wait at the turnstile for that request. A credit-free writer still waits there.
  const governor = new Governor(64 * MiB);
  const h = new Harness("strict", "memory");
  Object.defineProperty(h, "governor", { value: governor });
  const path = await h.open();
  let blocker: Grant | null = null;
  try {
    const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
    blocker = governor.tryAdmit({ label: "blocker", minimumBytes: free - MiB, spillable: false });
    if (blocker === null) throw new Error("no blocker");
    const b = governor
      .admitGroup({
        label: "B asks",
        grants: [{ label: "B asks", minimumBytes: blocker.held, spillable: false }],
      })
      .then((grants) => {
        for (const grant of grants) grant.close();
        return "served";
      });
    await turn();
    // Continuous writers (each turn ends with another queued): the turnstile closes.
    for (let k = 0; k < WRITER_TURN_LIMIT; k++) governor.writerTurnEnded(false);
    const closed = governor.turnstile();
    expect(closed, "closed").not.toBeNull();
    void closed?.catch(() => undefined);
    expect(governor.turnstileWaiters).toBe(1);
    const keeping = await path.begin({ holdsCredit: true });
    const plain = path.begin();
    for (let t = 0; t < 50 && governor.turnstileWaiters < 2; t++) await turn();
    expect(governor.turnstileWaiters, "a credit-free writer waits there").toBe(2);
    keeping.rollback();
    blocker.close();
    blocker = null;
    expect(await b).toBe("served");
    (await plain).rollback();
  } finally {
    blocker?.close();
    await h.close();
  }
}, 60_000);

it("ROLLBACK TO restoring a read-write transaction passes a closed turnstile with its read pin (#77 review)", async () => {
  // BEGIN; SAVEPOINT; SET TRANSACTION READ ONLY; a read takes the snapshot (the read pin);
  // ROLLBACK TO restores read-write and begins the writer transaction while holding that pin
  // (`#applyModes`): it skips the turnstile, so it is not left waiting for a request that may
  // need the pin's credit.
  const w = await sqlWorld(64, 2);
  const [a, other] = w.clients;
  if (a === undefined || other === undefined) throw new Error("clients");
  let blocker: Grant | null = null;
  try {
    await other.query("CREATE TABLE small (id integer PRIMARY KEY)");
    await other.query("INSERT INTO small VALUES (1)");
    await a.query("BEGIN");
    await a.query("SAVEPOINT s");
    await a.query("SET TRANSACTION READ ONLY");
    await a.query("SELECT id FROM small");
    const free = w.governor.capBytes - w.governor.reserveBytes - w.governor.usedBytes;
    blocker = w.governor.tryAdmit({ label: "blocker", minimumBytes: free - MiB, spillable: false });
    if (blocker === null) throw new Error("no blocker");
    const b = w.governor
      .admitGroup({
        label: "B asks",
        grants: [{ label: "B asks", minimumBytes: blocker.held, spillable: false }],
      })
      .then((grants) => {
        for (const grant of grants) grant.close();
        return "served";
      });
    await turn();
    for (let k = 0; k < WRITER_TURN_LIMIT; k++) w.governor.writerTurnEnded(false);
    const closed = w.governor.turnstile();
    expect(closed, "closed").not.toBeNull();
    void closed?.catch(() => undefined);
    const restored = a.query("ROLLBACK TO s").then(
      () => "done",
      (error: unknown) => String((error as { sqlState?: string }).sqlState),
    );
    const answer = await Promise.race([
      restored,
      new Promise<string>((resolve) => setTimeout(() => resolve("pending"), 2_000)),
    ]);
    expect(answer, "past the turnstile, holding its pin").toBe("done");
    await a.query("ROLLBACK");
    blocker.close();
    blocker = null;
    expect(await b).toBe("served");
  } finally {
    blocker?.close();
    await w.close();
  }
}, 60_000);
