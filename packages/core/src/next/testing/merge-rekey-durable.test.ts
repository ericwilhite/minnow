/**
 * A MERGE that changes keys, gives them up and hands them on is one commit with its children, what
 * their triggers wrote and its forwards: after a crash at any of its writes, and where its memory
 * runs out, it is whole or absent.
 *
 * Law: every write is atomic (docs, sql/dml.mdx); a statement that needs more memory than the limit
 * allows fails with 53200 and changes nothing (docs, sql/changing-keys.mdx, "Limits").
 */
import { expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

vi.setConfig({ testTimeout: heavyTestTimeout(240_000) });

/** Parents 1 to `rows`, a multiple of 4, each with one child of its own number. */
const setupOf = (rows: number): string[] => [
  "CREATE TABLE p (id INT PRIMARY KEY, v INT, pad TEXT)",
  "CREATE TABLE c (n INT PRIMARY KEY, r INT REFERENCES p (id) ON DELETE NO ACTION)",
  "CREATE TABLE log (n INT, o INT, r INT)",
  `CREATE TRIGGER hears AFTER UPDATE ON c FOR EACH ROW BEGIN
     INSERT INTO log VALUES (NEW.n, OLD.r, NEW.r); END`,
  `INSERT INTO p SELECT n, n, repeat('x', 200) FROM generate_series(1, ${String(rows)}) s(n)`,
  `INSERT INTO c SELECT n, n FROM generate_series(1, ${String(rows)}) s(n)`,
];
const ADDED = 5;
/** Every fourth parent goes, the first of the four takes its key, and the others get new ones. */
const mergeOf = (rows: number): string => `
  MERGE INTO p USING (
    SELECT n, CASE n % 4 WHEN 0 THEN 0 WHEN 1 THEN n + 3 ELSE n + ${String(10 * rows)} END AS k
    FROM generate_series(1, ${String(rows + ADDED)}) g(n)
  ) s ON p.id = s.n
  WHEN MATCHED AND s.k = 0 THEN DELETE
  WHEN MATCHED THEN UPDATE SET id = s.k
  WHEN NOT MATCHED THEN INSERT (id, v) VALUES (s.n + ${String(100 * rows)}, s.n)`;

/** "before" or "after" where every row and old key is as it was, or as the MERGE leaves it. */
const stateOf = async (db: MinnowDatabase, rows: number): Promise<string> => {
  const moved = (n: string): string =>
    `CASE WHEN ${n} > ${String(rows)} THEN ${n} + ${String(100 * rows)}
          WHEN ${n} % 4 = 0 THEN ${n} WHEN ${n} % 4 = 1 THEN ${n} + 3
          ELSE ${n} + ${String(10 * rows)} END`;
  const count = async (from: string, right: string): Promise<string> =>
    (await db.query(`SELECT count(*)::int, count(*) FILTER (WHERE ${right})::int FROM ${from}`))
      .tuples()
      .join();
  const asked = Array.from({ length: 200 }, (_, k) => 1 + Math.floor((k * rows) / 200));
  const keys = await db.resolveKeys("p", asked);
  const kept = rows - rows / 4 + ADDED;
  const whole = (n: number): string => `${String(n)},${String(n)}`;
  const [asBefore, asAfter] = [
    [await count("p", "id = v"), await count("c", "r = n"), await count("log", "true")],
    [
      await count("p", `id = ${moved("v")} AND (v > ${String(rows)} OR v % 4 <> 0)`),
      await count("c", `r = ${moved("n")}`),
      await count("log", `o = n AND n % 4 <> 0 AND r = ${moved("n")}`),
    ],
  ].map((found) => found.join(" "));
  const leads = (to: (key: number) => number): boolean =>
    asked.every((key, k) => keys[k] === to(key));
  if (asBefore === [whole(rows), whole(rows), whole(0)].join(" ") && leads((key) => key))
    return "before";
  if (
    asAfter === [whole(kept), whole(rows), whole(rows - rows / 4)].join(" ") &&
    leads((key) => (key % 4 === 0 ? key : key % 4 === 1 ? key + 3 : key + 10 * rows))
  )
    return "after";
  return `${String(asBefore)} | ${String(asAfter)} | ${JSON.stringify(keys.slice(0, 8))}`;
};

// The larger one writes most of its log before it commits.
it.each([8, 4_000])(
  "a MERGE of %i rows is whole or absent after a crash at any write",
  async (rows) => {
    /** How many writes the MERGE makes, and what a crash at its write `at` leaves. */
    const attempt = async (
      crash: "killAtStep" | "crashAtStep" | null,
      at = 0,
      seed = 1,
    ): Promise<{ readonly writes: number; readonly left: string }> => {
      // Set when the MERGE starts: the disk reads it at each write.
      const options: { seed: number; killAtStep?: number; crashAtStep?: number } = { seed };
      const disk = new SimDisk(options);
      const backend = new SimBackend(disk);
      const db = await MinnowDatabase.open({ backend });
      for (const sql of setupOf(rows)) await db.execute(sql);
      const from = disk.steps;
      if (crash !== null) options[crash] = from + at;
      const isAnswered = await db.execute(mergeOf(rows)).then(
        () => true,
        () => false,
      );
      const writes = disk.steps - from;
      if (disk.crashes === 0) disk.powerLoss();
      await db.close().catch(() => undefined);
      backend.restart();
      const again = await MinnowDatabase.open({ backend });
      const left = await stateOf(again, rows);
      expect(await again.checkIntegrity()).toMatchObject({ ok: true, brokenKeyForwards: [] });
      await again.close();
      if (isAnswered) expect(left).toBe("after");
      return { writes, left };
    };
    const whole = await attempt(null);
    expect(whole.left).toBe("after");
    expect(whole.writes).toBeGreaterThan(rows > 8 ? 4 : 0);
    const left = new Set<string>();
    for (let at = 0; at < whole.writes; at++) {
      left.add((await attempt("killAtStep", at)).left);
      // Chance decides how much of a write outlives a power loss.
      for (let seed = 1; seed <= (rows > 8 ? 2 : 6); seed++)
        left.add((await attempt("crashAtStep", at, seed)).left);
    }
    expect([...left].sort()).toEqual(["after", "before"]);
  },
);

it.each([
  [24, 100_000, "53200"],
  [24, 10_000, "ok"],
  [32, 10_000, "ok"],
  [64, 40_000, "ok"],
] as const)("at %i MiB a MERGE of %i rows ends with %s", async (cap, rows, expected) => {
  const db = await MinnowDatabase.open({
    backend: new MemoryBackend(),
    memoryLimitBytes: cap * 1024 * 1024,
  });
  try {
    for (const sql of setupOf(rows)) await db.execute(sql);
    const state = await db.execute(mergeOf(rows)).then(
      () => "ok",
      (error: unknown) => (error as { sqlState?: unknown }).sqlState,
    );
    expect(state).toBe(expected);
    expect(await stateOf(db, rows)).toBe(state === "ok" ? "after" : "before");
    // It gave its memory back.
    await db.execute("UPDATE p SET id = -1 WHERE id = 4");
    expect(await db.resolveKey("p", 4)).toBe(-1);
    expect(await db.checkIntegrity()).toMatchObject({ ok: true, brokenKeyForwards: [] });
  } finally {
    await db.close();
  }
});
