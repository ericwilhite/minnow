/**
 * A probe for a faster plan asks for no more memory than the progress reserve.
 *
 * Law (memory/README.md, "Optional work"): work a statement can do without asks for the reserve at
 * most, and for less than the statement's own next step; it takes more only when that is free at
 * once, and gives up when it is not: the answer is the same. So no large request that nobody needs
 * stands at the head of the admission queue, where every other statement waits behind it; no probe
 * waits for memory its statement would not wait for, in a trigger's body either; and because every
 * probe is that small, none has to be skipped when several queries plan at once.
 *
 * Found in the 32 MB hang of 2026-12-23: a GROUP BY's dictionary probe (exec/agg/dictionary-probe.ts)
 * asked for its whole read bound, 27.9 MB of a 32 MB cap, and waited at the head of the queue for
 * an idle writer to return its memory. The writer could not, and every statement hung behind a
 * request nobody needed. The first fix skipped each probe over the reserve that had to wait. At
 * the default 256 MB the bound is 32.6 MB, just over: with eight cold queries at once, one probe
 * in eight was skipped and its query took the slow plan.
 */
import { afterAll, afterEach, expect, it, vi } from "vitest";
import { createReach, OPTIONAL_PROBE_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { setPlanSizingCacheEnabled } from "../exec/plan-sizing-cache.js";
import type { Governor, Grant } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { PrepaidQueryGovernor } from "../owner/prepaid-query.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 60_000 });
afterEach(() => {
  vi.restoreAllMocks();
  rowHooksTuning.enabled = true;
  setPlanSizingCacheEnabled(true);
});

const MiB = 1024 * 1024;
const SUITE = "optional probe";
const reach = createReach(SUITE, OPTIONAL_PROBE_REACH);
const PROBE = /\/(aggregate|percentile|star)-domain-planning$/u;

async function open(capBytes: number) {
  const owner = await publicOwner({ capBytes });
  const db = new MinnowDatabaseClient(owner.client, {
    ready: Promise.resolve(),
    status: () => "ready",
    subscribeStatus: () => () => undefined,
    close: () => owner.close(),
  });
  const { governor, path } = owner.core.harness;
  return { db, governor, path, close: () => owner.close() };
}

/** Writes the rows in memory to pages (`quiesce` alone leaves the last ones in the memtable). */
async function writeOut(path: Awaited<ReturnType<typeof open>>["path"]) {
  await path.recycleLog();
  await path.quiesce();
}

interface Step {
  readonly probe: boolean;
  readonly bytes: number;
}

function minimumBytes(parts: ReadonlyArray<{ readonly minimumBytes: number }>): number {
  return parts.reduce((sum, part) => sum + part.minimumBytes, 0);
}

/**
 * Follows every `*-domain-planning` admission: the most one asked for, and what became of the
 * memory it read through. `refuse(n, probe)` says whether to refuse the `n`th charge of the reads
 * of the `probe`th probe since `seen.probes` was last set to 0. `steps` has what every
 * query asked for, granted or not, in order.
 */
function watchProbes(
  governor: Governor,
  refuse: (n: number, probe: number) => boolean = () => false,
) {
  const seen = { probes: 0, largest: 0, grew: 0, refusedGrowth: 0, mostCharges: 0 };
  const steps: Step[] = [];
  const follow = (grant: Grant) => {
    let charges = 0;
    const probe = seen.probes;
    const allocate = grant.allocate.bind(grant);
    grant.allocate = (bytes) => {
      charges++;
      seen.mostCharges = Math.max(seen.mostCharges, charges);
      if (refuse(charges, probe)) return false;
      const grows = grant.allocated + bytes > grant.held;
      const allocated = allocate(bytes);
      if (grows) seen[allocated ? "grew" : "refusedGrowth"]++;
      return allocated;
    };
  };
  const step = (label: string, bytes: number) => {
    if (label.startsWith("query#")) steps.push({ probe: PROBE.test(label), bytes });
  };
  const asked = (bytes: number) => {
    seen.probes++;
    seen.largest = Math.max(seen.largest, bytes);
  };
  const admitGroup = governor.admitGroup.bind(governor);
  governor.admitGroup = async (options) => {
    const bytes = minimumBytes(options.grants);
    step(options.label, bytes);
    const grants = await admitGroup(options);
    if (!PROBE.test(options.label)) return grants;
    asked(bytes);
    for (const grant of grants) if (grant.label === "reader") follow(grant);
    return grants;
  };
  // An uncontended admission is taken as one grant and split into its parts at once.
  let splitting = false;
  const tryAdmit = governor.tryAdmit.bind(governor);
  governor.tryAdmit = (options) => {
    step(options.label, options.minimumBytes);
    const grant = tryAdmit(options);
    if (grant === null) return null;
    if (PROBE.test(options.label)) {
      asked(options.minimumBytes);
      splitting = true;
    } else if (splitting && options.label === "reader") {
      splitting = false;
      follow(grant);
    }
    return grant;
  };
  return Object.assign(seen, { steps });
}

const KINDS = ["aggregate", "percentile"] as const;
const SQL = {
  aggregate: "SELECT k, count(*) AS c, sum(n) AS s FROM t GROUP BY k ORDER BY k",
  percentile:
    "SELECT k, percentile_cont(0.5) WITHIN GROUP (ORDER BY x) AS s FROM t GROUP BY k ORDER BY k",
} as const;

/** Creates `t` with `count` rows of `keys` keys, each padded with `pad` letters, and its model. */
async function fill(db: MinnowDatabaseClient, count: number, keys: number, pad: number) {
  await db.execute("CREATE TABLE t (id INT PRIMARY KEY, k TEXT, n INT, x DOUBLE PRECISION)");
  await db.execute(
    `INSERT INTO t SELECT g, 'key' || (g % ${String(keys)}) || repeat('p', ${String(pad)}), g % 101, g % 101 FROM generate_series(1, ${String(count)}) s(g)`,
  );
  const model = new Map<string, number[]>();
  for (let g = 1; g <= count; g++) {
    const key = `key${String(g % keys)}${"p".repeat(pad)}`;
    const values = model.get(key) ?? [];
    values.push(g % 101);
    model.set(key, values);
  }
  const wanted = (kind: (typeof KINDS)[number]) =>
    [...model]
      .sort(([a], [b]) => (a < b ? -1 : 1))
      .map(([k, values]) => {
        if (kind === "aggregate")
          return { k, c: values.length, s: values.reduce((sum, n) => sum + n, 0) };
        const sorted = values.slice().sort((a, b) => a - b);
        const at = (sorted.length - 1) / 2;
        return { k, s: ((sorted[Math.floor(at)] ?? 0) + (sorted[Math.ceil(at)] ?? 0)) / 2 };
      });
  return async (kind: (typeof KINDS)[number], name: string) => {
    const result = await db.query(SQL[kind]);
    expect(
      result.rows().map((row) => ({
        ...row,
        ...("c" in row ? { c: Number(row.c) } : {}),
        s: Number(row.s),
      })),
      name,
    ).toEqual(wanted(kind));
  };
}

const seeds = seedsFor(
  SUITE,
  Array.from({ length: 16 }, (_, k) => k + 1),
);
it.each(seeds)(
  "asks for the reserve at most, and takes more only when it is free (seed %i)",
  async (seed) => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const pick = <T>(values: readonly T[]): T => values[Math.floor(random() * values.length)] as T;
    const store = await open(pick([32, 32, 48, 64]) * MiB);
    const { db, governor, path } = store;
    try {
      const wide = random() < 0.4;
      const check = wide
        ? await fill(db, 300, 20, 30_000)
        : await fill(db, pick([300, 1500, 4000]), pick([3, 20, 200]), pick([0, 40, 900]));
      const probes = watchProbes(governor);
      for (let round = 0; round < 6; round++) {
        const kind = pick(KINDS);
        if (random() < 0.5) await writeOut(path);
        const pressure = pick(["none", "holder", "holder", "queued"] as const);
        let holder: Grant | null = null,
          queued: Promise<Grant> | null = null;
        if (pressure !== "none") {
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          holder = governor.tryAdmit({
            label: "a competing query",
            minimumBytes: Math.floor(
              free * pick(pressure === "queued" ? [0.01, 0.01, 0.7] : [0.3, 0.7, 0.95]),
            ),
            spillable: false,
          });
          if (pressure === "queued")
            queued = governor.admit({
              label: "a request ahead",
              minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes + 1,
              spillable: false,
            });
          queued?.catch(() => undefined);
        }
        const before = { ...probes };
        // The competing query ends a little later: whatever else the statement needs may wait for it.
        const leave = setTimeout(() => holder?.close(), 20);
        const ahead = queued?.then(
          (grant) => {
            grant.close();
          },
          () => undefined,
        );
        await check(kind, `${kind}, ${pressure}, round ${String(round)}`);
        if (probes.probes > before.probes) reach.reach(`${kind} probe made`);
        if (probes.grew > before.grew) reach.reach("grew past what it asked for");
        if (probes.refusedGrowth > before.refusedGrowth) reach.reach("refused more, and gave up");
        clearTimeout(leave);
        holder?.close();
        await ahead;
      }
      expect(probes.largest, "the most a probe asked for").toBeLessThanOrEqual(
        governor.reserveBytes,
      );
    } finally {
      await store.close();
    }
  },
);

it("does not keep the plan that a refused probe left", async () => {
  const store = await open(64 * MiB);
  try {
    const check = await fill(store.db, 1500, 1500, 400);
    await writeOut(store.path);
    let refuse = true;
    const probes = watchProbes(store.governor, () => refuse);
    await check("aggregate", "refused");
    expect(probes.mostCharges, "the probe was refused").toBe(1);
    refuse = false;
    probes.probes = 0;
    await check("aggregate", "with room again");
    expect(probes.probes, "the statement asks again").toBeGreaterThan(0);
    probes.probes = 0;
    await check("aggregate", "the plan is kept");
    expect(probes.probes, "a complete answer is kept").toBe(0);
  } finally {
    await store.close();
  }
});

// A read that finds no room ends the probe, whichever charge it is: never an error, and never a
// wrong answer from half a probe. A statement may size itself several times, with a probe each
// time: one refused after another succeeded leaves nothing of the plan the first one chose.
const STAR =
  "SELECT a.v AS x, b.v AS y, count(*) AS c FROM f JOIN a ON a.k = f.a JOIN b ON b.k = f.b GROUP BY a.v, b.v";
it.each(["recent rows", "dictionary pages", "plain pages"] as const)(
  "answers the same whichever charge of its reads is refused: %s",
  async (rows) => {
    const store = await open(64 * MiB);
    const { db } = store;
    try {
      const plain = rows === "plain pages";
      const check = await fill(db, 1500, plain ? 1500 : 20, plain ? 400 : 0);
      await db.execute("CREATE TABLE f (id INT PRIMARY KEY, a TEXT, b TEXT)");
      await db.execute(
        "INSERT INTO f SELECT g, 'k' || (g % 7), 'k' || (g % 5) FROM generate_series(1, 700) s(g)",
      );
      for (const name of ["a", "b"]) {
        await db.execute(`CREATE TABLE ${name} (k TEXT PRIMARY KEY, v TEXT)`);
        await db.execute(
          `INSERT INTO ${name} SELECT 'k' || g, '${name}' || g FROM generate_series(0, 6) s(g)`,
        );
      }
      const star = async (name: string) => {
        const found = (await db.query(STAR))
          .rows()
          .map((row) => `${String(row.x)} ${String(row.y)} ${String(row.c)}`);
        const wanted = Array.from(
          { length: 35 },
          (_, g) => `a${String(g % 7)} b${String(g % 5)} 20`,
        );
        expect(found.sort(), name).toEqual(wanted.sort());
      };
      if (rows !== "recent rows") await writeOut(store.path);
      // A finished probe over dictionaries is kept, and answers until the table's pages change.
      const forget = async (...tables: string[]) => {
        if (rows === "dictionary pages") {
          for (const table of tables) await db.execute(`UPDATE ${table} SET id = id WHERE id = 1`);
          await writeOut(store.path);
        }
        probes.probes = 0;
      };
      const all = async (name: string) => {
        for (const kind of KINDS) {
          await forget("t");
          await check(kind, `${kind}, ${name}`);
          expect(probes.probes, `${kind} probes`).toBeGreaterThan(0);
        }
        await forget("f");
        await star(`star, ${name}`);
        expect(probes.probes, "star probes").toBeGreaterThan(0);
      };
      let refused = 0,
        after = false,
        what: "none" | "charge" | "probe" = "none";
      const probes = watchProbes(store.governor, (charge, probe) => {
        if (what === "none") return false;
        const n = what === "charge" ? charge : probe;
        return after ? n >= refused : n === refused;
      });
      // The size of a plan is kept while its tables stay the same, and then no probe is made.
      setPlanSizingCacheEnabled(false);
      await all("nothing refused");
      const most = probes.mostCharges;
      expect(most, "the probe charges what it reads").toBeGreaterThan(0);
      for (what of ["probe", "charge"] as const) {
        const last = what === "probe" ? 6 : most;
        const step = Math.ceil(last / 40);
        for (refused = 1; refused <= last; refused += step)
          for (after of [false, true])
            await all(`${what} ${String(refused)}${after ? " and later" : ""}`);
      }
      expect(await db.checkIntegrity()).toMatchObject({ ok: true });
    } finally {
      await store.close();
    }
  },
);

/** `watchProbes` for the queries a native command funds; `refused` ends each of their probes. */
function watchNativeProbes(refused: () => boolean): { readonly steps: Step[] } {
  const steps: Step[] = [];
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked with .call(this).
  const admitGroup = PrepaidQueryGovernor.prototype.admitGroup;
  vi.spyOn(PrepaidQueryGovernor.prototype, "admitGroup").mockImplementation(async function (
    this: PrepaidQueryGovernor,
    options,
  ) {
    const probe = PROBE.test(options.label);
    steps.push({ probe, bytes: minimumBytes(options.grants) });
    const grants = await admitGroup.call(this, options);
    if (probe && refused())
      for (const grant of grants) if (grant.label === "reader") grant.allocate = () => false;
    return grants;
  });
  return { steps };
}

// A trigger body's query takes its memory from the governor like any other where the ordinary writer
// runs it, and from the command's root where a native command does. Its probe is funded on the same
// path as its own steps: asking for less than the next of them, it never waits for memory they
// would not.
const BODIES = {
  grouped: "UPDATE w SET c = c + 7 WHERE k IN (SELECT k FROM t GROUP BY k HAVING min(id) <> 3)",
  distinct: "UPDATE w SET c = c + 7 WHERE k <> 'key3' AND k IN (SELECT DISTINCT k FROM t)",
  deleted: "DELETE FROM w WHERE k IN (SELECT k FROM t GROUP BY k HAVING min(id) = 3)",
} as const;
it.each(
  ([true, false] as const).flatMap((ordinary) =>
    [28, 32, 48, 64, 72, 96, 256].map(
      (cap) => [cap, ordinary ? "ordinary writer" : "native command", ordinary] as const,
    ),
  ),
)(
  "asks for less than the statement's own next step in a trigger's body (%i MB, %s)",
  async (cap, _, ordinary) => {
    let refused = false;
    const store = await open(cap * MiB);
    const { db, governor, path } = store;
    rowHooksTuning.enabled = ordinary;
    const probes = ordinary
      ? watchProbes(governor, () => refused)
      : watchNativeProbes(() => refused);
    try {
      await fill(db, 1500, 20, 0);
      await db.execute("CREATE TABLE w (k TEXT PRIMARY KEY, c INT)");
      let id = 0;
      for (const [name, body] of Object.entries(BODIES)) {
        await db.execute(`CREATE TABLE ${name} (id INT PRIMARY KEY)`);
        await db.execute(`CREATE TRIGGER on_${name} AFTER INSERT ON ${name} BEGIN ${body}; END`);
        for (const pages of [false, true])
          for (refused of [false, true]) {
            const at = `${name}${pages ? ", pages" : ""}${refused ? ", refused" : ""}`;
            await db.execute("DELETE FROM w");
            await db.execute("INSERT INTO w SELECT 'key' || g, 0 FROM generate_series(0, 19) s(g)");
            if (pages) {
              // The change makes the probe look again: it keeps what it found in unchanged pages.
              await db.execute("UPDATE t SET n = n WHERE id = 1");
              await writeOut(path);
            }
            probes.steps.length = 0;
            await db.execute(`INSERT INTO ${name} VALUES (${String(++id)})`);
            const steps = [...probes.steps];
            const last = steps.map(({ probe }) => probe).lastIndexOf(true);
            expect(last, `${at}: a probe was made`).toBeGreaterThanOrEqual(0);
            const asked = Math.max(...steps.map(({ probe, bytes }) => (probe ? bytes : 0)));
            const next = Math.max(...steps.slice(last + 1).map(({ bytes }) => bytes));
            expect(asked, `${at}: beside the statement's own next step`).toBeLessThan(next);
            const rows = (await db.query("SELECT k, c FROM w ORDER BY k")).rows();
            const keys = Array.from({ length: 20 }, (_, g) => `key${String(g)}`).sort();
            expect(rows, at).toEqual(
              name === "deleted"
                ? keys.filter((k) => k !== "key3").map((k) => ({ k, c: 0 }))
                : keys.map((k) => ({ k, c: k === "key3" ? 0 : 7 })),
            );
          }
      }
    } finally {
      await store.close();
    }
  },
);

it("finds the faster plan for eight cold queries at once at the default cap", async () => {
  const store = await open(256 * MiB);
  const { db, governor, path } = store;
  try {
    await db.execute(
      "CREATE TABLE f (id INT PRIMARY KEY, city TEXT, status TEXT, note TEXT, amt DOUBLE PRECISION)",
    );
    await db.execute(
      "INSERT INTO f SELECT g, 'city' || (g % 40), 's' || (g % 5), 'note ' || (g % 900) || repeat('n', g % 60), g % 977 FROM generate_series(1, 20000) s(g)",
    );
    await writeOut(path);
    const probes = watchProbes(governor);
    for (const sql of [
      "SELECT city, status, avg(amt) FROM f GROUP BY city, status",
      "SELECT city, min(note), max(status) FROM f GROUP BY city",
      "SELECT city, percentile_cont(0.5) WITHIN GROUP (ORDER BY amt) FROM f GROUP BY city",
    ]) {
      // One recent row beside the pages: the whole read bound is then just over the reserve.
      await db.execute("UPDATE f SET amt = amt WHERE id = 7");
      probes.probes = 0;
      await Promise.all(
        Array.from({ length: 8 }, (_, k) => db.query(`${sql} LIMIT ${String(100_000 + k)}`)),
      );
      expect(probes.probes, sql).toBeGreaterThan(0);
    }
    expect(8 * probes.largest, "eight probes at once leave room for the queries").toBeLessThan(
      governor.capBytes / 4,
    );
    expect(probes.refusedGrowth, "probes that gave up").toBe(0);
  } finally {
    await store.close();
  }
});

afterAll(() => {
  reach.assertReached();
});
