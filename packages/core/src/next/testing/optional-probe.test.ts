/**
 * A probe for a faster plan never waits for more memory than the progress reserve.
 *
 * Law (memory/README.md, "Optional work"): a statement takes a large amount of memory for work it
 * can do without only when the governor can give it at once. Otherwise it does without: the answer
 * is the same, and no large request the statement does not need stands at the head of the admission
 * queue, where every other statement's admission waits behind it. A request within the reserve,
 * which ordinary admissions leave free, takes its turn.
 *
 * Found in the 32 MB hang of 2026-12-23: a GROUP BY's dictionary probe (exec/agg/dictionary-probe.ts)
 * asked for its whole read bound, 27.9 MB of a 32 MB cap, and waited at the head of the queue for
 * an idle writer to return its memory. The writer could not, and every statement hung behind a
 * request nobody needed.
 */
import { afterAll, expect, it, vi } from "vitest";
import { createReach, OPTIONAL_PROBE_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { Governor, type Grant } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 60_000 });

const MiB = 1024 * 1024;
const SUITE = "optional probe";
const reach = createReach(SUITE, OPTIONAL_PROBE_REACH);

/** What each `*-domain-planning` admission met: served inside its own call, or left waiting
 * (`turns`: within the reserve). */
function watchProbes(governor: Governor) {
  const seen = { served: 0, waited: 0, turns: 0, skipped: 0 };
  const probe = /\/(aggregate|percentile|star)-domain-planning$/u;
  const admitGroup = governor.admitGroup.bind(governor);
  governor.admitGroup = (options) => {
    if (!probe.test(options.label)) return admitGroup(options);
    const seenGrant = { served: false };
    const stop = governor.observeGrants((event) => {
      if (event.label === options.label) seenGrant.served = true;
    });
    const admitted = admitGroup(options);
    stop();
    const bytes = options.grants.reduce((sum, part) => sum + part.minimumBytes, 0);
    const waited = bytes > governor.reserveBytes ? "waited" : "turns";
    seen[seenGrant.served ? "served" : waited]++;
    return admitted;
  };
  const tryAdmit = governor.tryAdmit.bind(governor);
  governor.tryAdmit = (options) => {
    const grant = tryAdmit(options);
    if (grant !== null && probe.test(options.label)) seen.served++;
    return grant;
  };
  // Asked only by optional work, just before its admission.
  const canAdmit = governor.canAdmitOptional.bind(governor);
  governor.canAdmitOptional = (bytes, includesProgress) => {
    const now = canAdmit(bytes, includesProgress);
    if (!now) seen.skipped++;
    return now;
  };
  return seen;
}

it("answers for optional work by the queue and by the credit holders keep idle", async () => {
  const governor = new Governor(32 * MiB);
  const ordinary = governor.capBytes - governor.reserveBytes;
  const holder = governor.tryAdmit({ label: "holder", minimumBytes: MiB, spillable: false });
  if (holder === null) throw new Error("nothing else holds memory");
  expect(governor.canAdmitOptional(MiB, true)).toBe(true);
  // Behind a queued request, even work that has the room would wait: it is skipped.
  const ahead = governor.admit({ label: "ahead", minimumBytes: ordinary, spillable: false });
  expect(governor.canAdmitOptional(MiB, true)).toBe(false);
  holder.close();
  (await ahead).close();
  // What an owner keeps idle is asked for, as growth asks for it, and the admission is then served.
  const owner = governor.tryAdmit({ label: "owner", minimumBytes: 8 * MiB, spillable: false });
  if (owner === null) throw new Error("the queue is empty");
  expect(governor.canAdmitOptional(ordinary, false), "an owner that returns nothing").toBe(false);
  owner.onIdleRequest?.(() => {
    owner.release(owner.held - owner.allocated);
  });
  expect(governor.canAdmitNow(ordinary, false)).toBe(false);
  expect(governor.canAdmitOptional(ordinary, false)).toBe(true);
  const grant = governor.tryAdmit({ label: "probe", minimumBytes: ordinary, spillable: false });
  expect(grant?.held).toBe(ordinary);
  grant?.close();
  owner.close();
});

const KINDS = ["aggregate", "percentile"] as const;
const SQL = {
  aggregate: "SELECT k, count(*) AS c, sum(n) AS s FROM t GROUP BY k ORDER BY k",
  percentile:
    "SELECT k, percentile_cont(0.5) WITHIN GROUP (ORDER BY x) AS s FROM t GROUP BY k ORDER BY k",
} as const;

const seeds = seedsFor(
  SUITE,
  Array.from({ length: 12 }, (_, k) => k + 1),
);
it.each(seeds)(
  "takes a large amount of memory for a faster plan at once or not at all (seed %i)",
  async (seed) => {
    reach.beginHistory();
    const random = mulberry32(seed);
    const pick = <T>(values: readonly T[]): T => values[Math.floor(random() * values.length)] as T;
    const owner = await publicOwner({ capBytes: pick([32, 48, 64]) * MiB });
    const db = new MinnowDatabaseClient(owner.client, {
      ready: Promise.resolve(),
      status: () => "ready",
      subscribeStatus: () => () => undefined,
      close: () => owner.close(),
    });
    const { governor, path } = owner.core.harness;
    try {
      const count = pick([300, 1500, 4000]),
        keys = pick([3, 20, 200]);
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, k TEXT, n INT, x DOUBLE PRECISION)");
      await db.execute(
        `INSERT INTO t SELECT g, 'key' || (g % ${String(keys)}), g % 101, g % 101 FROM generate_series(1, ${String(count)}) s(g)`,
      );
      const model = new Map<string, number[]>();
      for (let g = 1; g <= count; g++) {
        const key = `key${String(g % keys)}`;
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
      const probes = watchProbes(governor);
      for (let round = 0; round < 6; round++) {
        const kind = pick(KINDS);
        if (random() < 0.5) await path.quiesce();
        const pressure = pick(["none", "holder", "holder", "queued"] as const);
        let holder: Grant | null = null,
          queued: Promise<Grant> | null = null;
        if (pressure !== "none") {
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          holder = governor.tryAdmit({
            label: "a competing query",
            // Behind a queued request even a probe that has the room must not queue.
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
        const result = await db.query(SQL[kind]);
        const name = `${kind}, ${pressure}, round ${String(round)}`;
        expect(
          result.rows().map((row) => ({
            ...row,
            ...("c" in row ? { c: Number(row.c) } : {}),
            s: Number(row.s),
          })),
          name,
        ).toEqual(wanted(kind));
        expect(probes.waited, `${name}: a probe waited for more than the reserve`).toBe(0);
        if (probes.served > before.served) reach.reach(`${kind} probe served`);
        if (probes.skipped > before.skipped)
          reach.reach(
            pressure === "queued" ? "skipped behind a queued request" : "skipped beside a holder",
          );
        clearTimeout(leave);
        holder?.close();
        await ahead;
      }
    } finally {
      await owner.close();
    }
  },
);

afterAll(() => {
  reach.assertReached();
});
