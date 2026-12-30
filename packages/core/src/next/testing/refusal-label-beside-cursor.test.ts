/**
 * What a refusal beside an open cursor promises.
 *
 * Law (next/memory/README.md, the refusal's label; docs, Memory): 53200 with `overCap: false`
 * says "it fits once they finish": the same statement runs when the cursor has closed. With
 * `overCap: true` it can never fit: it is refused then too. An app gives up on the second kind.
 *
 * The generated part is what the cursor's snapshot keeps: rows still in memory, a memtable that a
 * reopen replayed from the log and a flush then replaced, or stored rows only.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { createReach, REFUSAL_LABEL_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { column, schema, table } from "../../engine/schema.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { openOwner } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

const MIB = 1024 * 1024;
const shape = schema([
  table("t", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] }),
  table("u", { id: column.integer(), txt: column.text() }, { primaryKey: ["id"] }),
]);

async function connect(backend: MemoryBackend, cap: number) {
  const owner = await openOwner({ backend, memoryLimitBytes: cap });
  const channel = new MessageChannel();
  owner.accept(channel.port2);
  const protocol = new ProtocolClient();
  await protocol.connect(channel.port1);
  return {
    db: new MinnowDatabaseClient(protocol, { ready: Promise.resolve() }),
    close: async () => {
      protocol.close();
      channel.port1.close();
      channel.port2.close();
      await owner.close();
    },
  };
}

interface Refusal {
  readonly sqlState?: string;
  readonly overCap?: boolean;
  readonly message: string;
}

for (const seed of seedsFor("next-refusal-label", [16_016, 16_017]))
  it(`a refusal beside a cursor says whether a retry can succeed (seed ${String(seed)})`, async () => {
    const reach = createReach("refusal labels beside a cursor", REFUSAL_LABEL_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.record({
          cap: fc.constantFrom(48, 64, 96),
          // The last write is what a reopen replays into memory.
          last: fc.integer({ min: 1, max: 6 }),
          stored: fc.constantFrom(0, 8, 16),
          reopen: fc.boolean(),
          cursors: fc.constantFrom(1, 1, 2),
          frameRows: fc.constantFrom(2, 10),
          // The new value, as a part of the cap: near the most that fits (about a quarter).
          part: fc.double({ min: 0.08, max: 0.3, noNaN: true }),
        }),
        async (c) => {
          reach.beginHistory();
          const cap = c.cap * MIB;
          const backend = new MemoryBackend();
          let opened = await connect(backend, cap);
          try {
            await opened.db.migrate(shape);
            let id = 0;
            const fill = (rows: number) =>
              opened.db.insert(
                "t",
                Array.from({ length: rows }, () => ({ id: ++id, body: "x".repeat(MIB) })),
              );
            for (let k = 0; k < c.stored; k += 4) await fill(4);
            await fill(c.last);
            if (c.reopen) {
              await opened.close();
              opened = await connect(backend, cap);
            }
            const { db } = opened;
            const open: Array<AsyncIterator<unknown>> = [];
            for (let k = 0; k < c.cursors; k++) {
              const frames = db.cursor("SELECT id, body FROM t", [], { frameRows: c.frameRows });
              const cursor = frames[Symbol.asyncIterator]();
              await cursor.next();
              open.push(cursor);
            }
            const row = { id: 1, txt: "y".repeat(Math.floor(c.part * cap)) };
            const insert = () =>
              db.insert("u", [row]).then(
                () => null,
                (error: unknown) => error as Refusal,
              );
            const beside = await insert();
            for (const cursor of open) await cursor.return?.();
            if (beside === null) {
              reach.reach("answered beside the cursor");
              return;
            }
            expect(beside).toMatchObject({ sqlState: "53200" });
            const alone = await insert();
            if (beside.overCap === true) {
              expect(alone, `never fits, it said: ${beside.message}`).toMatchObject({
                sqlState: "53200",
                overCap: true,
              });
              reach.reach("never fits");
            } else {
              expect(alone?.message ?? null, `retry, it said: ${beside.message}`).toBeNull();
              reach.reach(c.reopen ? "retried after a reopen" : "retried on the first owner");
            }
          } finally {
            await opened.close();
          }
        },
      ),
      {
        seed,
        numRuns: 40,
        examples: [
          [
            {
              cap: 96,
              last: 1,
              stored: 8,
              reopen: false,
              cursors: 2,
              frameRows: 2,
              part: 0.2728417217731476,
            },
          ],
          [
            {
              cap: 96,
              last: 1,
              stored: 8,
              reopen: false,
              cursors: 2,
              frameRows: 2,
              part: 27_465_146 / (96 * MIB),
            },
          ],
        ],
      },
    );
    reach.assertReached();
  });
