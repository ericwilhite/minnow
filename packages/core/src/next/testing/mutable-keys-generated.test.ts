/**
 * Rows are found by every key they ever had.
 *
 * Law: docs, offline sync and rekeying. The rules are written down as a small model
 * (mutable-keys-model.test-support.ts), and never taken from the engine's answers. Random schemas
 * (keys of every type, one or two columns; children that are checked or NOT ENFORCED; a table that
 * references itself; a child whose key holds its reference; generated columns, CHECKs, indexes,
 * triggers) live through random histories: rekeys of one row and many, swaps, cycles, chains, shifts
 * and merges, through SQL, batch methods and prepared statements; writes by old keys; transactions,
 * savepoints and refusals; time; compaction; an owner that closes, dies or loses power; two tabs.
 *
 * After each step: every row, every generated column and trigger row, every key a step has named by
 * `=` and by `resolveKeys`, and random comparisons in every documented form and place equal the
 * model's; a refusal is one the model names; `checkIntegrity()` finds nothing, and no table of the
 * engine shows. Which wrong designs these checks reject: mutable-keys-designs.test.ts.
 *
 * Limits: what a live query sees is in mutable-keys-live.test.ts. No key expires in the same
 * millisecond it is asked for. Rules that need a certain statement are in mutable-keys-rules.test.ts.
 */
import { afterAll, it, vi } from "vitest";
import { createReach, MUTABLE_KEYS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { KeyModel } from "./mutable-keys-model.test-support.js";
import { Draw, History, randomTables } from "./mutable-keys-history.test-support.js";
import { EnginePeer, play } from "./mutable-keys-play.test-support.js";
import { DAY, World } from "./mutable-keys-world.test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("mutable keys", MUTABLE_KEYS_REACH);
afterAll(() => {
  reach.assertReached();
});
const HISTORIES = 5;

for (const seed of seedsFor("next-mutable-keys", [0x4b01, 0x4b02, 0x4b03, 0x4b04, 0x4b05, 0x4b06]))
  it(`rows are found by every key they had (seed ${String(seed)})`, async () => {
    for (let k = 0; k < HISTORIES; k++) {
      reach.beginHistory();
      const draw = new Draw(seed * 1000 + k);
      const tables = randomTables(draw);
      // The default is ten days; 0 turns forwarding off.
      const retention = draw.one([undefined, undefined, undefined, 3 * DAY, 0]);
      const world = await World.open(tables, {
        seed,
        ...(retention === undefined ? {} : { retention }),
      });
      try {
        const model = new KeyModel(tables, retention ?? 10 * DAY);
        if (retention === 0) reach.reach("forwarding turned off");
        await play(
          draw,
          tables,
          model,
          new EnginePeer(world),
          new History(world, model, draw),
          { steps: 25, asked: 5 },
          {
            reach: (state) => {
              if ((MUTABLE_KEYS_REACH as readonly string[]).includes(state))
                reach.reach(state as (typeof MUTABLE_KEYS_REACH)[number]);
            },
          },
        );
      } finally {
        await world.close();
      }
    }
  });
