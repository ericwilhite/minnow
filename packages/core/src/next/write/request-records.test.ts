/**
 * Request records appended while the log makes them wait (write/log.ts `#later`): under queue
 * pressure, or behind a streamed append.
 *
 * Law: format/ledger.ts "Outcomes by kind": a refusal or a no-op is recorded durably by a frame
 * that carries its own request (and failure); access/write-path.ts: a clean close never leaves a
 * log the next open refuses; strict, an acknowledged record survives a power cut; relaxed, a crash
 * can lose the newest records but never alter one.
 *
 * #91 r4 review (P1): `recordOutcome` encodes into the write path's one shared body writer, and
 * `LogAppender.append` kept a view of those bytes while it waited, so a record encoded meanwhile
 * (another connection's refusal or no-op) overwrote them. A clean reopen then refused the log
 * (LogCorruptionError), or replayed one request's outcome under another's identity.
 *
 * Generated: durability × groups of two to four records started together, from different clients
 * (a refusal whose code is 1 to 48 characters, with a SQLSTATE or none; or a no-op with counts) ×
 * the wait: queue pressure (relaxed records queue without a flush: the groups repeat past the
 * log's 1 MiB queue), behind a streamed append (an insert larger than the queue, started first),
 * or none × the end: a clean reopen, or a power cut.
 * Oracle: the reopen succeeds; every record the write path accepted is in the reopened ledger with
 * its own outcome (after a relaxed power cut, every one still there is its own).
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, REQUEST_RECORDS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { CommitRequest } from "../access/write-path.js";
import { LogAppender } from "./log.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  powerLossImage,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

vi.setConfig({ testTimeout: 600_000 });

const recordArb = fc.oneof(
  fc.record({
    code: fc.string({ minLength: 1, maxLength: 48 }),
    sqlState: fc.option(fc.constantFrom("42703", "23505", "22003"), { nil: null }),
  }),
  fc.record({ counts: fc.dictionary(fc.constantFrom("t", "u", "v"), fc.nat(9)) }),
);
const caseArb = fc.record({
  durability: fc.constantFrom("strict" as const, "relaxed" as const),
  groups: fc.array(fc.array(recordArb, { minLength: 2, maxLength: 4 }), {
    minLength: 1,
    maxLength: 6,
  }),
  wait: fc.constantFrom(
    "queue pressure" as const,
    "behind a streamed append" as const,
    "none" as const,
  ),
  end: fc.constantFrom("clean reopen" as const, "power cut" as const),
});

/** Records past the log's 1 MiB queue at about 100 bytes a frame. */
const PRESSURE_RECORDS = 14_000;

const hex = (bytes: Uint8Array) =>
  [...bytes].map((byte) => byte.toString(16).padStart(2, "0")).join("");
type Kept = ReturnType<Harness["path"]["ledger"]["checkpoint"]>;
/** Each outcome the ledger holds, by client and sequence: its failure, or its counts. */
function outcomes(entries: Kept): Map<string, string> {
  const map = new Map<string, string>();
  for (const entry of entries)
    for (const outcome of entry.outcomes)
      map.set(
        `${entry.clientId}:${String(outcome.sequence)}`,
        JSON.stringify(outcome.failure ?? outcome.counts),
      );
  return map;
}

for (const seed of seedsFor("next-request-records", [0x91a1, 0x91a2]))
  it(`records that wait in the log keep their own bytes (seed ${String(seed)})`, async () => {
    const reach = createReach("request records", REQUEST_RECORDS_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        reach.beginHistory();
        const h = new Harness(c.durability, "sim");
        await h.open();
        const appends = vi.spyOn(LogAppender.prototype, "append");
        let reopened: Harness | null = null;
        try {
          const expected = new Map<string, string>();
          const clients = [1, 2, 3, 4].map((k) => new Uint8Array(16).fill(k));
          let sequence = 0;
          let recorded = 0;
          const group = async (records: (typeof c.groups)[number]) => {
            sequence++;
            const sent = records.map((record, k) => {
              const request: CommitRequest = {
                clientId: clients[k] ?? new Uint8Array(16),
                sequence,
                sentAtMs: 1,
                counts: "counts" in record ? record.counts : {},
                ...("code" in record ? { failure: record } : {}),
              };
              expected.set(
                `${hex(request.clientId)}:${String(sequence)}`,
                JSON.stringify(request.failure ?? request.counts),
              );
              return h.path.recordOutcome(request);
            });
            for (const receipt of await Promise.all(sent))
              if (c.durability === "strict") await receipt.durable;
            recorded += records.length;
          };
          let stream: Promise<unknown> | null = null;
          if (c.wait === "behind a streamed append") {
            const table = await (async () => {
              let id = 0;
              await autocommit(h.path, async (s) => {
                id =
                  (
                    await s.changeCatalog({
                      kind: "createTable",
                      table: tableInput("big", [column("id", INT), column("v", TEXT)]),
                    })
                  ).id ?? 0;
              });
              return id;
            })();
            // The table's own commit is not a record that waited.
            appends.mockClear();
            let started: () => void = () => undefined;
            const streaming = new Promise<void>((resolve) => {
              started = resolve;
            });
            // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its appender
            const appendStream = LogAppender.prototype.appendStream;
            const entered = vi
              .spyOn(LogAppender.prototype, "appendStream")
              .mockImplementation(function (
                this: LogAppender,
                ...args: Parameters<LogAppender["appendStream"]>
              ) {
                const run = appendStream.apply(this, args);
                started();
                return run;
              });
            // About 2 MiB of rows in one commit: more than the queue, so it streams.
            const n = 2048;
            const value = "x".repeat(1024);
            stream = autocommit(h.path, (s) =>
              s
                .table(table)
                .insert(
                  batch(
                    ints(Array.from({ length: n }, (_, k) => k)),
                    texts(Array.from({ length: n }, () => value)),
                  ),
                  null,
                ),
            );
            // The records start once the insert holds the log's streamed append.
            await Promise.race([streaming, stream]);
            entered.mockRestore();
          }
          if (c.wait === "queue pressure" && c.durability === "relaxed")
            while (recorded < PRESSURE_RECORDS)
              for (const records of c.groups) await group(records);
          else for (const records of c.groups) await group(records);
          await stream;
          // A record that waited is appended again once its wait ends (the insert's own body is
          // the only large one).
          const recordAppends = appends.mock.calls.filter(([body]) => body.length < 4096).length;
          const waited = recordAppends > recorded;
          appends.mockRestore();
          const live = outcomes(h.path.ledger.checkpoint());
          for (const [key, outcome] of expected)
            expect(live.get(key), `${key}: recorded live`).toBe(outcome);
          if (c.end === "clean reopen") {
            await h.reopen();
            reopened = h;
          } else {
            const image = powerLossImage(h.disk);
            await h.close();
            reopened = new Harness(c.durability, "sim", undefined, image);
            await reopened.open();
          }
          const replayed = outcomes(reopened.path.ledger.checkpoint());
          for (const [key, outcome] of expected) {
            const after = replayed.get(key);
            if (c.durability === "strict" || c.end === "clean reopen")
              expect(after, `${key}: replayed`).toBe(outcome);
            else if (after !== undefined) expect(after, `${key}: replayed as itself`).toBe(outcome);
          }
          reach.reach(c.durability);
          reach.reach(c.end);
          if (waited && c.wait !== "none") reach.reach(`waited: ${c.wait}`);
          if (c.groups.some((records) => new Set(records.map((r) => JSON.stringify(r))).size > 1))
            reach.reach("records of different bytes started together");
        } finally {
          appends.mockRestore();
          if (reopened !== null && reopened !== h) await reopened.close();
          else await h.close().catch(() => undefined);
        }
      }),
      { seed, numRuns: 30 },
    );
    reach.assertReached();
  });
