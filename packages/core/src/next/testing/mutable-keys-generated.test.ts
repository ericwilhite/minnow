import { afterAll, expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { KeyModel } from "./mutable-keys-model.test-support.js";
import { Draw, History, randomTables } from "./mutable-keys-history.test-support.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { EnginePeer, play } from "./mutable-keys-play.test-support.js";
import { DAY, World } from "./mutable-keys-world.test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });
const ONLY_OFF = process.env.OFF === "1";
if (ONLY_OFF) {
  const proto = MinnowDatabaseClient.prototype as any;
  proto.resolveKey ??= (_: string, k: unknown) => Promise.resolve(k);
  proto.resolveKeys ??= (_: string, k: unknown) => Promise.resolve(k);
  const next = History.prototype.next;
  History.prototype.next = function (inside) {
    for (;;) { const step = next.call(this, inside); if (!/^mergeKey|^update\(\w+, \{ keys/.test(step.text)) return step; }
  };
}
const counts = new Map<string, number>();
afterAll(() => {
  console.log(
    [...counts]
      .sort((a, b) => a[1] - b[1])
      .map(([k, v]) => `${k}:${v}`)
      .join("\n"),
  );
});

for (const seed of seedsFor("next-mutable-keys", [0x4b01, 0x4b02, 0x4b03, 0x4b04]))
  it(`rows are found by every key they had (seed ${String(seed)})`, async () => {
    for (let k = 0; k < Number(process.env.N ?? 4); k++) {
      const draw = new Draw(seed * 1000 + k);
      const tables = randomTables(draw);
      const retention = ONLY_OFF ? 0 : 10 * DAY;
      const world = await World.open(tables, { seed, ...(ONLY_OFF ? {} : { retention }) });
      try {
        const model = new KeyModel(tables, retention);
        await play(
          draw,
          tables,
          model,
          new EnginePeer(world),
          new History(world, model, draw),
          { steps: 25, asked: 6 },
          {
            reach: (s) => {
              counts.set(s, (counts.get(s) ?? 0) + 1);
            },
          },
        );
      } finally {
        await world.close();
      }
    }
    expect(1).toBe(1);
  });
