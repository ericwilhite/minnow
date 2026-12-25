/**
 * A write step that relief cannot fund waits in the governor beside its statement's holdings
 * (`#waitForRows`), and is served once another holder releases: never refused part way.
 *
 * Before (#56 at 9ddbec1be) the memtable charge refused here ("write path memtable needs a
 * minimum above the cap … 0 available"), though the step fits once the other holder releases.
 * Through SQL the shape needs a statement admitted beside another connection's read whose
 * memory then runs out under its rows (multi-row-beside-read.test.ts keeps that law); here the
 * pressure is placed directly: the writer's idle credit is allocated, and another holder takes
 * all free memory after the statement starts.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5, next/memory/README.md): a statement that fits once a finite
 * holder releases waits and is served; its waits end with its cancellation; PostgreSQL statement
 * atomicity for a cancelled statement.
 */
import { afterEach, expect, it } from "vitest";
import { ConflictKind } from "../access/modify.js";
import { Governor, type Grant } from "../memory/governor.js";
import { need } from "./bytes.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locatedRowsOf,
  locators,
  rowsOf,
  rules,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";
import type { WritePathImpl } from "./engine.js";

const MiB = 1 << 20;
const PENDING = Symbol("pending");
const within = <T>(work: Promise<T>, ms: number) =>
  Promise.race([
    work,
    new Promise<typeof PENDING>((resolve) => {
      setTimeout(() => {
        resolve(PENDING);
      }, ms);
    }),
  ]);

for (const cancelled of [false, true])
  it(`a write step waits for rows beside another holder, then is ${cancelled ? "cancelled" : "written"}`, async () => {
    const h = new Harness("strict", "memory", 2);
    const governor = new Governor(32 * MiB);
    Object.defineProperty(h, "governor", { value: governor });
    const path: WritePathImpl = await h.open();
    const undo: Array<() => void> = [];
    let other: Grant | null = null;
    try {
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", TEXT)]),
            })
          ).id ?? 0;
      });
      const tx = await path.begin();
      const cancel = new AbortController();
      const statement = tx.statement({ rules, signal: cancel.signal });
      try {
        // What the statement keeps while it waits: the writer's (an executing query registers
        // its own grants too).
        statement.waitHoldings = () => ({ grants: [], lent: path.writerHoldings() });
        // No credit of the writer's own to fund rows from (its row, commit and merge accounts;
        // its metadata step stays prepaid), and no room for them: another holder (finite: it
        // releases below) takes the free memory.
        const [rows, , commits, merge] = path.writerHoldings().grants;
        for (const grant of [rows, commits, merge]) {
          if (grant === undefined) continue;
          const idle = grant.held - grant.allocated - grant.loaned;
          if (idle > 0 && grant.allocate(idle)) undo.push(() => grant.free(idle));
        }
        // It leaves 64 KiB: enough for the step's metadata (its rollback pin), not for its rows.
        const free = governor.capBytes - governor.reserveBytes - governor.usedBytes - 65536;
        other = governor.tryAdmit({
          label: "another holder",
          minimumBytes: free,
          spillable: false,
        });
        if (other === null) throw new Error("the other holder");
        const waitsBefore = path.maintenance.rowWaits;
        const ids = [1, 2, 3, 4];
        const write = Promise.resolve(
          statement.table(t).insert(batch(ints(ids), texts(ids.map(() => "w".repeat(MiB)))), null),
        ).then(
          () => "written" as const,
          (error: unknown) => error,
        );
        expect(await within(write, 500), "it waits beside the other holder").toBe(PENDING);
        expect(path.maintenance.rowWaits - waitsBefore, "in the governor, for its rows").toBe(1);
        if (cancelled) {
          cancel.abort(new Error("cancelled by the test"));
          const outcome = await within(write, 1_000);
          expect(outcome, "cancellation ends the wait").not.toBe(PENDING);
          expect(outcome).not.toBe("written");
          statement.rollback();
          tx.rollback();
        } else {
          other.close();
          other = null;
          for (const step of undo.splice(0)) step();
          expect(await within(write, 5_000), "served once the other holder releases").toBe(
            "written",
          );
          await statement.end();
          await tx.commit(null);
        }
      } finally {
        other?.close();
        for (const step of undo.splice(0)) step();
        statement.rollback();
        tx.rollback();
      }
      const view = path.pin();
      try {
        expect((await rowsOf(view, t)).map((row) => row[0])).toEqual(cancelled ? [] : [1, 2, 3, 4]);
      } finally {
        view.release();
      }
      expect(path.failure).toBeNull();
    } finally {
      other?.close();
      for (const step of undo) step();
      await h.close();
    }
  }, 60_000);

afterEach(() => {
  Governor.stallAfterMs = null;
});

/**
 * A DELETE, an UPDATE of an indexed column and an ON CONFLICT arbiter check each admit a step
 * before they allocate (LIVE_KEY_WRITER_UNSTEPPED). Before, only inserts did: a delete's
 * tombstones, marks, key batch and key copies, an update's delete half and parent-key checks, and
 * the arbiters' encoded keys grew the row account on demand, and beside a finite holder they were
 * refused part way, 53200 "write path memtable needs a minimum above the cap: plan smaller batches
 * (6400 bytes, 0 available)", although each completes once the holder releases. 100 rows whose
 * indexed text is 4,000 bytes: their keys grow the key batch to 512 KiB.
 *
 * Each waits in the governor for its rows, then is written once the holder releases; is ended by
 * its statement's cancellation, writing nothing; and is refused typed, 53200, writing nothing, when
 * the holder is permanent, so it could never be served (GOVERNOR-WAIT-POLICY point 5).
 */
for (const kind of ["delete", "update", "arbiters"] as const)
  for (const outcome of ["written", "cancelled", "never served"] as const)
    it(`a live ${kind} step waits for rows beside another holder, then is ${outcome}`, async () => {
      Governor.stallAfterMs = 10_000;
      const h = new Harness("strict", "sim", undefined, undefined, { merges: { mode: "off" } });
      const path: WritePathImpl = await h.open();
      const governor = h.governor;
      const undo: Array<() => void> = [];
      let other: Grant | null = null;
      let lifetime: (() => void) | null = null;
      const close = () => {
        lifetime?.();
        lifetime = null;
        other?.close();
        other = null;
      };
      const wide = (tag: string) =>
        texts(Array.from({ length: 100 }, (_, r) => `${tag}${String(r)}`.padEnd(4000, "c")));
      try {
        let t = 0;
        await autocommit(path, async (s) => {
          t =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("t", [column("id", TEXT, false), column("c", TEXT)]),
              })
            ).id ?? 0;
        });
        const c = need(need(path.catalog.table(t)).columns[1]).id;
        let index = 0;
        await autocommit(path, async (s) => {
          index =
            (
              await s.changeCatalog({
                kind: "createIndex",
                index: {
                  name: "c",
                  tableId: t,
                  columnIds: [c],
                  unique: kind === "arbiters",
                  role: "secondary",
                },
              })
            ).id ?? 0;
        });
        const ids = texts(Array.from({ length: 100 }, (_, r) => `k${String(r)}`));
        await autocommit(path, (s) => s.table(t).insert(batch(ids, wide("a")), null));
        const read = async () => {
          const view = path.pin();
          try {
            return (await rowsOf(view, t)).map((row) => row.map(String)).sort();
          } finally {
            view.release();
          }
        };
        const before = await read();
        const tx = await path.begin();
        const cancel = new AbortController();
        const statement = tx.statement({ rules, signal: cancel.signal });
        let waitingRead: Promise<string[][]> | undefined;
        const out = {
          kinds: new Uint8Array(100),
          locators: new Float64Array(100),
          earlier: new Int32Array(100),
          indexIds: new Int32Array(100),
        };
        try {
          statement.waitHoldings = () => ({ grants: [], lent: path.writerHoldings() });
          const located = (await locatedRowsOf(statement.view, t)).map((row) => row.locator);
          // No idle credit of the writer's own to fund rows from (its row, commit and merge
          // accounts), and no free memory: another holder takes it.
          const [rows, , commits, merge] = path.writerHoldings().grants;
          let taken = 0;
          for (const grant of [rows, commits, merge]) {
            if (grant === undefined) continue;
            const idle = grant.held - grant.allocated - grant.loaned;
            if (idle > 0 && grant.allocate(idle)) {
              taken += idle;
              undo.push(() => grant.free(idle));
            }
          }
          // It leaves 64 KiB: enough for the step's metadata, not for its rows.
          other = governor.tryAdmit({
            label: "another holder",
            minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes - 65536,
            spillable: false,
          });
          if (other === null) throw new Error("the other holder");
          const held = other;
          // Held for good, with the writer credit taken above: the step's need is then above
          // what the cap could ever give it (the governor's test, `registerPermanent`).
          if (outcome === "never served")
            lifetime = governor.registerPermanent(() => held.held + taken, "another holder");
          const waitsBefore = path.maintenance.rowWaits;
          // Arbiters: the even rows' keys are taken, the odd rows' are new.
          const proposed = batch(
            texts(Array.from({ length: 100 }, (_, r) => `n${String(r)}`)),
            texts(
              Array.from({ length: 100 }, (_, r) =>
                `${r % 2 === 0 ? "a" : "z"}${String(r)}`.padEnd(4000, "c"),
              ),
            ),
          );
          const write = (async () => {
            if (kind === "delete")
              await statement.table(t).delete(batch(locators(located, t)), null);
            else if (kind === "update")
              await statement
                .table(t, { assigned: [c] })
                .update(batch(locators(located, t), wide("b")), null);
            else await statement.table(t).conflicts(proposed, [index], out);
          })().then(
            () => "written" as const,
            (error: unknown) => error,
          );
          if (outcome === "never served") {
            const refused = await within(write, 5_000);
            expect(refused, "refused, not hung").not.toBe(PENDING);
            expect((refused as { sqlState?: string }).sqlState, String(refused)).toBe("53200");
          } else {
            expect(await within(write, 300), "it waits beside the other holder").toBe(PENDING);
            expect(path.maintenance.rowWaits - waitsBefore, "in the governor, for its rows").toBe(
              1,
            );
            if (kind !== "arbiters") {
              // BEGIN (without READ ONLY) takes the writer turn even if the transaction only
              // reads. A read queued there must not stop the waiting mutation from finishing.
              waitingRead = path.begin().then(async (reader) => {
                const select = reader.statement({ rules, readOnly: true });
                try {
                  return (await rowsOf(select.view, t)).map((row) => row.map(String)).sort();
                } finally {
                  select.rollback();
                  reader.rollback();
                }
              });
              // Observe rejection even if an earlier assertion fails before we reach the read.
              void waitingRead.catch(() => undefined);
              await expect.poll(() => path.waitingWriters).toBe(1);
            }
          }
          if (outcome === "written") {
            close();
            for (const step of undo.splice(0)) step();
            expect(await within(write, 5_000), "served once the other holder releases").toBe(
              "written",
            );
            await statement.end();
            await (
              await tx.commit(null)
            ).durable;
          } else if (outcome === "cancelled") {
            cancel.abort(new Error("cancelled by the test"));
            const ended = await within(write, 1_000);
            expect(ended, "cancellation ends the wait").not.toBe(PENDING);
            expect(ended).not.toBe("written");
          }
        } finally {
          close();
          for (const step of undo.splice(0)) step();
          statement.rollback();
          tx.rollback();
        }
        expect(path.stepHeld, "no step keeps rows once the statement ends").toBe(false);
        const after = await read();
        if (outcome !== "written" || kind === "arbiters") expect(after).toEqual(before);
        else if (kind === "delete") expect(after).toEqual([]);
        else
          expect(after).toEqual(before.map(([id = "", value = ""]) => [id, `b${value.slice(1)}`]));
        if (waitingRead !== undefined)
          expect(
            await within(waitingRead, 5_000),
            "the queued read sees the settled write",
          ).toEqual(after);
        if (kind === "arbiters" && outcome === "written")
          expect(Array.from(out.kinds)).toEqual(
            Array.from({ length: 100 }, (_, r) =>
              r % 2 === 0 ? ConflictKind.existing : ConflictKind.none,
            ),
          );
        // The writer is usable after each outcome.
        await autocommit(path, (s) =>
          s.table(t).insert(batch(texts(["later"]), texts(["x"])), null),
        );
        expect(path.failure).toBeNull();
      } finally {
        close();
        for (const step of undo) step();
        await h.close();
      }
    }, 60_000);

/**
 * Rows that a reader's snapshot keeps are the reader's to return, not memory held for good. While
 * the reader is open the step waits; when it closes, they are the row account's free credit, and
 * the step needs only the rest. The law compares: the write ends as the same write does with no
 * reader. Before, those bytes counted twice (the snapshot's and the writer's), and the step was
 * refused as one that can never fit.
 */
it.each([3, 6, 9, 12, 15])(
  "a write of %i MiB waits for rows a closing reader returns, and ends as it does without one",
  async (size) => {
    const KEPT = 8 * MiB;
    const write = async (reader: boolean): Promise<{ outcome: string; waits: number }> => {
      const h = new Harness("strict", "memory");
      const governor = new Governor(40 * MiB);
      Object.defineProperty(h, "governor", { value: governor });
      const path: WritePathImpl = await h.open();
      try {
        let t = 0;
        await autocommit(path, async (s) => {
          const columns = [column("id", INT, false), column("v", TEXT)];
          const made = await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", columns),
          });
          t = made.id ?? 0;
        });
        const rows = path.writerHoldings().grants[0];
        if (rows === undefined) throw new Error("the row account");
        const { readers } = path.shared;
        const id = readers.open();
        if (reader) {
          expect(rows.tryGrow(KEPT)).toBe(true);
          expect(rows.allocate(KEPT)).toBe(true);
          readers.holdUntilOlderClose(
            () => {
              rows.free(KEPT);
            },
            () => KEPT,
          );
        }
        const before = path.maintenance.rowWaits;
        const outcome = autocommit(path, (statement) => {
          statement.waitHoldings = () => ({ grants: [], lent: path.writerHoldings() });
          return statement.table(t).insert(batch(ints([1]), texts(["w".repeat(size * MiB)])), null);
        }).then(
          () => "written",
          (error: unknown) => {
            const { sqlState, overCap } = error as { sqlState?: string; overCap?: boolean };
            return `${String(sqlState)}, overCap ${String(overCap)}`;
          },
        );
        const waiting = await within(outcome, 100);
        readers.close(id);
        const ended = await within(outcome, 5_000);
        expect(ended, "the write ends").not.toBe(PENDING);
        const waits = path.maintenance.rowWaits - before;
        return { outcome: String(ended), waits: waiting === PENDING ? waits : 0 };
      } finally {
        await path.quiesce();
        await h.close();
      }
    };
    const alone = await write(false);
    const beside = await write(true);
    expect(beside.outcome).toBe(alone.outcome);
    if (size === 12) expect(beside, "it waited").toEqual({ outcome: "written", waits: 1 });
  },
);
