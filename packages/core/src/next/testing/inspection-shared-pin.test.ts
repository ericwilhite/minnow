/**
 * Owner inspection (`describeCatalog`, `EXPLAIN`) in read-only transactions reports the session's
 * snapshot pin by identity, so a hold two sessions keep counts once (#77 r3 review finding 2).
 *
 * Law (#71 r6, memory/README.md "Knots": pins several statements share are counted once;
 * `StatementHoldings`: an engine statement reports its snapshots by identity, never a figure).
 * As a figure (`pinned`), two inspections keeping one 11 MiB hold counted it twice: 22 + 0.5 over
 * the cap where 11 + 0.5 + 0.5 fits, and the younger one was refused (`["served", "53200"]`).
 */
import { expect, it } from "vitest";
import { Governor, type PinSet, type PinSpace, type WaitingHoldings } from "../memory/governor.js";
import { MiB, sqlWorld } from "./sql-world.test-support.js";

it("two inspections whose sessions keep one hold are both served (identity, the governor)", async () => {
  const g = new Governor(20 * MiB);
  const hold = await g.admit({
    label: "a dropped table both snapshots see",
    minimumBytes: 11 * MiB,
    spillable: false,
  });
  // One region both sessions' snapshots keep: a union keeps it once.
  const space: PinSpace = { union: (sets) => (sets.length > 0 ? hold.held : 0) };
  const finite = await g.admitGroup({
    label: "finite",
    includesProgress: true,
    grants: [{ label: "finite", minimumBytes: 9 * MiB, spillable: false }],
  });
  const inspect = (label: string) => {
    const set: PinSet = { space };
    return g
      .admitGroup({
        label,
        includesProgress: true,
        holdings: () => ({ grants: [], pins: () => set }),
        grants: [{ label, minimumBytes: MiB / 2, spillable: false }],
      })
      .then(
        (grants) => {
          for (const grant of grants) grant.close();
          return "served";
        },
        (error: unknown) => (error as { sqlState?: string }).sqlState ?? String(error),
      );
  };
  const both = [inspect("A describeCatalog"), inspect("B describeCatalog")];
  await new Promise<void>((resolve) => setImmediate(resolve));
  for (const grant of finite) grant.close();
  expect(await Promise.all(both)).toEqual(["served", "served"]);
  hold.close();
  expect(g.usedBytes).toBe(0);
});

it("an inspection in a read-only transaction reports its snapshot by identity (the engine)", async () => {
  const w = await sqlWorld(64, 3);
  const [a, b, other] = w.clients;
  if (a === undefined || b === undefined || other === undefined) throw new Error("three clients");
  const seen: WaitingHoldings[] = [];
  const admitGroup = w.governor.admitGroup.bind(w.governor);
  w.governor.admitGroup = (options) => {
    if (options.label === "owner inspection" && options.holdings !== undefined)
      seen.push(options.holdings());
    return admitGroup(options);
  };
  try {
    await other.query("CREATE TABLE dropped (id integer PRIMARY KEY, v text)");
    await other.query("INSERT INTO dropped VALUES (1, $1)", ["d".repeat(200_000)]);
    for (const client of [a, b]) {
      await client.query("BEGIN READ ONLY");
      await client.query("SELECT 1");
    }
    await other.query("DROP TABLE dropped");
    await a.send({ t: "admin", session: 0, op: "describeCatalog", args: [] }).promise;
    await b.send({ t: "admin", session: 0, op: "explain", args: ["SELECT 1"] }).promise;
    expect(seen.length).toBe(2);
    const sets: PinSet[] = [];
    for (const holdings of seen) {
      // By identity, never a figure.
      expect(holdings.pinned).toBeUndefined();
      const set = holdings.pins?.();
      expect(set).toBeDefined();
      if (set !== undefined) sets.push(set);
    }
    const [first, second] = sets;
    if (first === undefined || second === undefined) throw new Error("two pin sets");
    // One hold both snapshots keep: counted once together.
    const alone = first.space.union([first]);
    expect(alone).toBeGreaterThan(0);
    expect(first.space.union([first, second])).toBe(alone);
    for (const client of [a, b]) await client.query("COMMIT");
  } finally {
    w.governor.admitGroup = admitGroup;
    await w.close();
  }
});
