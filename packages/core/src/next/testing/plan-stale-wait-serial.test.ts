/**
 * Every outcome of a history next/ answers is some serial order of the statements it acknowledged
 * (lead ruling 2026-11-30, #69 r8 review: an INSERT answered served whose trigger effect was lost,
 * and a CREATE answered served beside the DROP of its foreign key's table, matched no order at
 * all). Generated histories as plan-stale-wait-pglite draws them, and A acting again once every
 * waiter has arrived (`History.after`), with waiters that create a foreign key to t.
 *
 * Law: next/ is serializable over the writer turn: its final state (t's rows, a probe INSERT that
 * fires any trigger that survived, audit, the names taken, and what each relation a waiter or A
 * could create holds) equals running, one after another in some order, A's transaction (when it
 * committed) and each waiter next/ answered served, each of them served in that order too. A
 * waiter answered with an error or cancelled had no effect. Each order runs in PGlite (PostgreSQL
 * 18), inside one transaction rolled back after it, from the history's starting state.
 *
 * Every waiter that ran is in the order, served or not, and the order must give each the outcome
 * next/ gave it: served, or refused (#69 r10 review: a conditional CREATE refused 23505, which no
 * order gives, passed as "no effect"). Two exceptions are declared, each a conditional CREATE of
 * u refused 23505 as PostgreSQL refuses the race of catalog rows: A had created u, uncommitted,
 * when it arrived, and A committed (`CREATOR_RACE`); or A had and rolled back, and a waiter that
 * arrived before it created u (`WAITING_CREATOR_RACE`). Such a waiter is left out of the orders,
 * so the state compared shows it had no effect (#69 r11 review P2: it stayed a unit, and a served
 * creator reported refused, its table kept, passed). A prepared waiter is prepared on the
 * starting state and executed in its place in the order, as its held handle is (#69 r10 review P1
 * 1: replayed as its text, the order accepted a row its handle must not store).
 *
 * This is weaker than plan-stale-wait-pglite's oracle (PostgreSQL's own schedule, answers and
 * timing) and stronger where that oracle cannot reach: any history, any A statement after arrival,
 * no lock model needed. Answers are compared by outcome (served or refused), not by their
 * columns, rows or SQLSTATEs.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, PLAN_STALE_SERIAL_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { CREATOR_RACE, WAITING_CREATOR_RACE } from "./divergences.js";
import { planStaleReset } from "./plan-stale-wait-pglite-reset.test-support.js";
import {
  AFTER,
  CHANGES,
  ddl,
  finalState,
  history,
  minnow,
  reachable,
  RELEASE_AFTER,
  steps,
  render,
  served,
  waiter,
  type Answer,
  type History,
  type Waiter,
} from "./plan-stale-wait.test-support.js";

/**
 * What the final state also holds: each relation a waiter or A may create, by its contents, and
 * whether each name a waiter's DDL takes is taken. Derived from the waiters rendered, so a fourth
 * waiter's table or index is seen (#69 r10 review finding: `finalState`'s names stop at waiter 2,
 * and is frozen by the live histories).
 */
function serialState(h: History) {
  const created = ["kept", "u"];
  const names: string[] = [];
  for (const [i] of h.waiters.entries()) {
    created.push(`copy_${String(i)}`, `child_${String(i)}`);
    if (i > 2)
      names.push(`copy_${String(i)}`, `t_v_${String(i)}`, `t_c_${String(i)}`, `t_k_${String(i)}`);
  }
  return async (ask: (sql: string) => Promise<Answer>): Promise<string> => {
    const contents: string[] = [];
    for (const name of created) contents.push(await ask(`SELECT * FROM ${name} ORDER BY 1`));
    // Names `finalState` does not probe (past waiter 2): taken when CREATE INDEX of one fails 42P07.
    for (const name of names) {
      await ask("BEGIN");
      contents.push(`${name}: ${await ask(`CREATE INDEX ${name} ON pad (id)`)}`);
      await ask("ROLLBACK");
    }
    // audit before the probe as well as after it (`finalState`): the probe fires any trigger that
    // survived, and its own write hid a lost increment beside an extra trigger (#69 r9 review
    // finding 7: two such states gave byte-identical strings).
    const audit = await ask("SELECT n FROM audit");
    return [audit, await finalState(ask), ...contents].join("\n");
  };
}

/** Served or refused: what a serial order must give each waiter as next/ did. */
const outcome = (answer: Answer): "served" | "refused" =>
  answer.startsWith("ok ") ? "served" : "refused";

/** A's statements after arrival here: not those on relations only other generators create. */
const SERIAL_AFTER = Object.keys(AFTER).filter((key) => !(key in RELEASE_AFTER));
/** Histories with A acting again after arrival, and foreign-key waiters, up to four waiters. */
const drawnHistory: fc.Arbitrary<History> = history
  .chain((h) =>
    fc
      .record({
        after:
          h.holder === "transaction"
            ? fc.option(fc.constantFrom(...SERIAL_AFTER), { nil: undefined, freq: 2 })
            : fc.constant(undefined),
        child: fc.array(fc.boolean(), { minLength: h.waiters.length, maxLength: h.waiters.length }),
        extra: fc.option(waiter(h.change), { nil: undefined, freq: 2 }),
        // A foreign-key CREATE's table dropped by A, a third of the time (#69 r12 review P3: drawn
        // 0 to 9 times in 400 runs otherwise, and met in every seed only by its example).
        dropsParent: fc.constantFrom(false, false, true),
      })
      .map(({ after: drawn, child, extra, dropsParent }): History => {
        const after =
          child[0] === true && dropsParent && h.holder === "transaction" ? "drop t" : drawn;
        // No INSERT … RETURNING beside the INSERT trigger A's replacement of t brings (native
        // modification RETURNING is refused 0A000 with no one waiting; drawn once 400 runs per seed
        // reached it, #69 r13). An UPDATE or DELETE fires no INSERT trigger and keeps its RETURNING
        // (#69 r13 review P3).
        const triggered = after === "replace t with trigger";
        const inserts = (w: Waiter) =>
          w.verb === "insert" || w.verb === "insert select" || w.verb === "upsert";
        const waiters = h.waiters.map((w, i) =>
          child[i] === true && i === 0 ? { ...w, verb: "create child fk" as const } : w,
        );
        // A fourth waiter beside the base generator's three (#69 r9 review finding 9: appended only
        // below three, so none had four).
        const all = extra !== undefined ? [...waiters, extra] : waiters;
        return {
          ...h,
          waiters: triggered
            ? all.map((w) => (inserts(w) ? { ...w, returning: "none" as const } : w))
            : all,
          ...(after === undefined ? {} : { after }),
        };
      }),
  )
  // The fourth waiter too: the base generator's limits hold for it (#69 r18: seed 27073 drew a
  // DROP COLUMN w beside A's rolled-back DROP INDEX on w, which next/ refuses 2BP01 alone).
  .filter(reachable);
/**
 * #69 r9 review P1 1: u committed; a waiter changes t (run at once by PostgreSQL); a conditional
 * CREATE … AS of u reads t's k2 behind it; A, after both arrived, adds k2 (= 17) and drops u. Its
 * name check and its query are decided together, on one catalog (a skip kept from arrival beside
 * a query planned after A acknowledged it with no table).
 */
const conditionalHistory: fc.Arbitrary<History> = fc
  .record({
    end: fc.constantFrom<History["end"]>("COMMIT", "COMMIT", "ROLLBACK"),
    after: fc.constantFrom<string | undefined>("add k2 and drop u", "add k2 and drop u", undefined),
    extra: fc.option(waiter("none"), { nil: undefined, freq: 3 }),
  })
  .map(({ end, after, extra }): History => ({
    holder: "transaction",
    change: "none, u kept",
    end,
    waiters: [
      ddl("add column"),
      ddl("create u if not exists as"),
      ...(extra === undefined ? [] : [extra]),
    ],
    ...(after === undefined ? {} : { after }),
  }));
/**
 * #69 r10 review P1 1: t and its enum replaced, alike, while prepared waiters wait. A result naming
 * the enum (RETURNING *) is another type after A; one that does not (none, computed) is the same.
 */
const replacedTypeHistory: fc.Arbitrary<History> = fc
  .record({
    end: fc.constantFrom<History["end"]>("COMMIT", "COMMIT", "ROLLBACK"),
    waiters: fc.array(
      fc.record({
        verb: fc.constantFrom<Waiter["verb"]>("insert", "update", "delete"),
        returning: fc.constantFrom<Waiter["returning"]>("star", "star", "computed", "none"),
        prepared: fc.constantFrom(true, true, false),
      }),
      { minLength: 1, maxLength: 3 },
    ),
  })
  .map(({ end, waiters }): History => ({
    holder: "transaction",
    change: "recreate t and its enum",
    end,
    waiters: waiters.map((w) => ({
      ...w,
      column: "v",
      parameters: "none",
      cancel: false,
    })),
  }));
/**
 * #69 r10 review P1 2: two conditional creators of u. A holds the turn with an unrelated write, or
 * has only looked u up (a DROP … IF EXISTS of the missing u, #69 r11 review P1); a waiter's CREATE
 * TABLE IF NOT EXISTS u arrives with u free, and A creates u, conditionally or not, after it
 * arrived (never 23505: decided on its turn, it skips). Or A created u before it arrived: the race
 * PostgreSQL answers 23505 (`CREATOR_RACE`; after A's ROLLBACK, the second creator's race with the
 * first, `WAITING_CREATOR_RACE`).
 */
const creatorsHistory: fc.Arbitrary<History> = fc
  .record({
    end: fc.constantFrom<History["end"]>("COMMIT", "COMMIT", "ROLLBACK"),
    holder: fc.constantFrom(
      "write audit",
      "drop u if exists first",
      "create u if not exists first",
    ),
    after: fc.constantFrom("create u if not exists", "create u"),
    // A creator drops its u after the waiters arrived: the row they wait on is dead at its commit
    // (#69 r12 review P2: never drawn, so an oracle that accepted 23505 here went unseen).
    drops: fc.boolean(),
    second: fc.boolean(),
    extra: fc.option(waiter("none"), { nil: undefined, freq: 3 }),
  })
  .map(({ end, holder, after, drops, second, extra }): History => ({
    holder: "transaction",
    change: holder,
    end,
    waiters: [
      ddl("create u if not exists"),
      ...(second ? [ddl("create u if not exists")] : []),
      ...(extra === undefined ? [] : [extra]),
    ],
    ...(holder !== "create u if not exists first"
      ? { after }
      : drops
        ? { after: "add k2 and drop u" }
        : {}),
  }));
const serialHistory: fc.Arbitrary<History> = fc.oneof(
  { weight: 3, arbitrary: drawnHistory },
  { weight: 1, arbitrary: conditionalHistory },
  { weight: 1, arbitrary: replacedTypeHistory },
  { weight: 1, arbitrary: creatorsHistory },
);
/**
 * The races, the phantom creator, and #69 r8 review P1 2's foreign-key CREATE beside A's DROP of
 * its table, in every seed: each is a declared reach, and a draw reaches it only a few times in
 * a seed's runs.
 */
const EXAMPLES: readonly History[] = [
  {
    holder: "transaction",
    change: "none",
    end: "COMMIT",
    waiters: [ddl("create child fk")],
    after: "drop t",
  },
  ...(["COMMIT", "ROLLBACK"] as const).map((end): History => ({
    holder: "transaction",
    change: "create u if not exists first",
    end,
    waiters: [ddl("create u if not exists"), ddl("create u if not exists")],
  })),
  ...(["create u if not exists", "create u"] as const).map((after): History => ({
    holder: "transaction",
    change: "drop u if exists first",
    end: "COMMIT",
    waiters: [ddl("create u if not exists")],
    after,
  })),
  // #69 r12 review P2: A creates u, a conditional creator waits on A's row of u, A drops u and
  // commits: the row is dead, so PostgreSQL serves the waiter (never CREATOR_RACE).
  {
    holder: "transaction",
    change: "create u if not exists first",
    end: "COMMIT",
    waiters: [ddl("create u if not exists")],
    after: "add k2 and drop u",
  },
];

let pg: PGlite;
const pgCode = (error: unknown) => String((error as { code?: unknown }).code);
async function pgAnswer(sql: string, params: readonly unknown[] = []): Promise<Answer> {
  return pg.query<unknown[]>(sql, params as unknown[], { rowMode: "array" }).then(
    (result) =>
      served(
        result.fields.map((field) => field.name),
        result.rows,
      ),
    pgCode,
  );
}
/** Inside a savepoint: a failed statement leaves the order's transaction usable. */
async function step(sql: string, params: readonly unknown[] = []): Promise<Answer> {
  await pg.exec("SAVEPOINT s");
  const got = await pgAnswer(sql, params);
  await pg.exec(got.startsWith("ok ") ? "RELEASE SAVEPOINT s" : "ROLLBACK TO SAVEPOINT s");
  return got;
}
/** The final probe inside the order's transaction: its BEGIN/ROLLBACK as a savepoint. */
const probeAsk = (sql: string): Promise<Answer> =>
  sql === "BEGIN"
    ? pg.exec("SAVEPOINT probe").then(() => "ok [] []")
    : sql === "ROLLBACK"
      ? pg.exec("ROLLBACK TO SAVEPOINT probe").then(() => "ok [] []")
      : step(sql);

/** A unit of a serial order: A's transaction, or one waiter. */
type Unit = { readonly kind: "A" } | { readonly kind: "waiter"; readonly i: number };
function permutations<T>(items: readonly T[]): T[][] {
  if (items.length <= 1) return [[...items]];
  return items.flatMap((item, at) =>
    permutations([...items.slice(0, at), ...items.slice(at + 1)]).map((rest) => [item, ...rest]),
  );
}

/**
 * Whether waiter `w` is executed through a prepared handle in the order. SQL `PREPARE` takes only
 * a plannable statement; a prepared DDL statement (as next/'s protocol, and PostgreSQL's extended
 * protocol, prepare one) is analysed afresh at each execute, so it runs as its text.
 */
const throughHandle = (w: Waiter, i: number): boolean =>
  w.prepared && /^(?:INSERT|UPDATE|DELETE|SELECT)\b/.test(render(w, i).sql);

/** A parameter as an `EXECUTE` argument. */
const literal = (value: number | string) =>
  typeof value === "number" ? String(value) : `'${value.replaceAll("'", "''")}'`;

/**
 * Runs `order` from the starting state: null when A is not served in it, else the state and what
 * each waiter got. A prepared waiter is prepared first, on the starting state, and executed in its
 * place (a PREPARE that fails is its answer).
 */
async function runOrder(
  h: History,
  order: readonly Unit[],
): Promise<{ state: string; got: Map<number, Answer> } | null> {
  const change = CHANGES[h.change];
  if (change === undefined) throw new Error(h.change);
  await pg.exec("DEALLOCATE ALL");
  await pg.exec("BEGIN");
  try {
    const prepareFailed = new Map<number, Answer>();
    for (const unit of order) {
      if (unit.kind !== "waiter") continue;
      const w = h.waiters[unit.i];
      if (w === undefined) throw new Error("no waiter");
      if (!throughHandle(w, unit.i)) continue;
      const rendered = render(w, unit.i);
      const got = await step(`PREPARE w${String(unit.i)} AS ${rendered.postgres ?? rendered.sql}`);
      if (!got.startsWith("ok ")) prepareFailed.set(unit.i, got);
    }
    const got = new Map<number, Answer>();
    for (const unit of order) {
      if (unit.kind === "A") {
        const statements = [...change.postgres, ...(AFTER[h.after ?? ""]?.postgres ?? [])];
        for (const sql of statements) if (!(await step(sql)).startsWith("ok ")) return null;
        continue;
      }
      const w = h.waiters[unit.i];
      if (w === undefined) throw new Error("no waiter");
      const rendered = render(w, unit.i);
      const failed = prepareFailed.get(unit.i);
      if (failed !== undefined) got.set(unit.i, failed);
      else if (throughHandle(w, unit.i))
        got.set(
          unit.i,
          await step(
            rendered.params.length === 0
              ? `EXECUTE w${String(unit.i)}`
              : `EXECUTE w${String(unit.i)} (${rendered.params.map(literal).join(", ")})`,
          ),
        );
      else got.set(unit.i, await step(rendered.postgres ?? rendered.sql, rendered.params));
    }
    return { state: await serialState(h)(probeAsk), got };
  } finally {
    await pg.exec("ROLLBACK");
  }
}

/**
 * The declared exceptions: waiter `i`, a conditional CREATE of u, refused 23505 where A's catalog
 * row of u was uncommitted when it arrived. `CREATOR_RACE` when A committed that row, u still
 * there (#69 r12 review P2: A dropped u after the waiter arrived, so the row it waited on was dead
 * and PostgreSQL served it); otherwise, `WAITING_CREATOR_RACE` only if a waiter that arrived
 * before it was served and created u (its catalog row is the one this waiter raced). Null when
 * neither applies.
 */
function raced(
  h: History,
  actual: { readonly answers: ReadonlyArray<Answer | null>; readonly holderCommitted: boolean },
  i: number,
): typeof CREATOR_RACE.id | typeof WAITING_CREATOR_RACE.id | null {
  if (actual.answers[i] !== "23505" || h.waiters[i]?.verb !== "create u if not exists") return null;
  if (CHANGES[h.change]?.creates?.includes("u") !== true) return null;
  const dropped = (AFTER[h.after ?? ""]?.postgres ?? []).some((sql) =>
    /^DROP TABLE (?:IF EXISTS )?u$/u.test(sql),
  );
  if (actual.holderCommitted && !dropped) return CREATOR_RACE.id;
  const earlierCreator = h.waiters
    .slice(0, i)
    .some(
      (w, j) =>
        actual.answers[j]?.startsWith("ok ") === true &&
        steps(w, j).some((step) => "create" in step && step.create === "u"),
    );
  return earlierCreator ? WAITING_CREATOR_RACE.id : null;
}

for (const seed of seedsFor("next-plan-stale-serial", [0x69c1, 0x69c2]))
  it(`answers every history as some serial order of what it acknowledged (seed ${String(seed)})`, async () => {
    const reach = createReach("plan-stale serial", PLAN_STALE_SERIAL_REACH);
    const fresh = async () => {
      pg = new PGlite();
      return planStaleReset(pg);
    };
    let resetPostgres = await fresh();
    let histories = 0;
    try {
      await fc.assert(
        fc.asyncProperty(serialHistory, async (h) => {
          reach.beginHistory();
          // PGlite wears out on errors (54001 after 1,701 on a bare instance; see
          // plan-stale-wait-pglite.test-support.ts), and every order raises some: a fresh one.
          if (++histories % 80 === 0) {
            await pg.close();
            resetPostgres = await fresh();
          }
          const cancelled = new Set(h.waiters.flatMap((w, i) => (w.cancel ? [i] : [])));
          const actual = await minnow(h, cancelled, serialState(h), true);
          await resetPostgres(h);
          // Every waiter that ran: a cancelled one did not, nor did one refused in a declared race.
          const races = h.waiters.map((_, i) => raced(h, actual, i));
          const units: Unit[] = [
            ...(actual.holderCommitted ? [{ kind: "A" } as const] : []),
            ...h.waiters.flatMap((_, i): Unit[] =>
              actual.answers[i] === null || actual.answers[i] === undefined || races[i] !== null
                ? []
                : [{ kind: "waiter", i }],
            ),
          ];
          const states: string[] = [];
          let match = false;
          for (const order of permutations(units)) {
            const ran = await runOrder(h, order);
            if (ran === null) continue;
            const agrees = [...ran.got].every(([i, answer]) => {
              const actualAnswer = actual.answers[i];
              return (
                actualAnswer !== null &&
                actualAnswer !== undefined &&
                outcome(answer) === outcome(actualAnswer)
              );
            });
            states.push(`${JSON.stringify([...ran.got])}\n${ran.state}`);
            if (agrees && ran.state === actual.state) {
              match = true;
              break;
            }
          }
          expect(
            match,
            `${JSON.stringify(h)}: next/'s answers ${JSON.stringify(actual.answers)} and state\n${actual.state}\nmatch no serial order of what it acknowledged (outcomes compared, declared races ${JSON.stringify(races)} left out) (${String(states.length)} orders served every unit):\n${states.join("\n---\n")}`,
          ).toBe(true);
          // Credited from what happened, not what was asked (#69 r9 review finding 9): A's
          // statements after arrival count only when A committed them; a cancellation only when
          // it reached a waiter still waiting.
          const committed = actual.holderCommitted;
          const servedWaiter = actual.answers.some((answer) => answer?.startsWith("ok ") === true);
          if (h.after !== undefined && committed) reach.reach("A acts after a waiter arrived");
          if (h.after === "replace t with trigger" && committed && servedWaiter)
            reach.reach("a waiter served beside A's replacement of t and its trigger");
          if (
            h.waiters.some((w) => w.verb === "create child fk") &&
            h.after === "drop t" &&
            committed
          )
            reach.reach("a foreign-key CREATE beside A's DROP of its table");
          if (units.length >= 3) reach.reach("three or more acknowledged statements");
          if (
            h.change === "recreate t and its enum" &&
            committed &&
            h.waiters.some(
              (w, i) => w.prepared && w.returning === "star" && actual.answers[i] === "0A000",
            )
          )
            reach.reach("a prepared waiter refused across its replaced enum");
          if (
            h.change === "recreate t and its enum" &&
            committed &&
            h.waiters.some(
              (w, i) =>
                w.prepared &&
                w.returning !== "star" &&
                actual.answers[i]?.startsWith("ok ") === true,
            )
          )
            reach.reach("a prepared waiter served across a replaced table whose result type stays");
          const creators = h.waiters.flatMap((w, i) =>
            w.verb === "create u if not exists" ? [i] : [],
          );
          if (
            h.after === "create u if not exists" &&
            committed &&
            creators.some((i) => actual.answers[i]?.startsWith("ok ") === true)
          )
            reach.reach("a conditional creator served beside A's later creation of its name");
          // Only the race with A's own row counts here (#69 r11 review P2: four ROLLBACK histories,
          // the race between two waiters, were credited to it).
          if (races.includes(CREATOR_RACE.id))
            reach.reach("a conditional creator refused in the race PostgreSQL refuses");
          if (races.includes(WAITING_CREATOR_RACE.id))
            reach.reach("a conditional creator refused in two waiters' race after A's ROLLBACK");
          if (
            h.change === "drop u if exists first" &&
            h.after !== undefined &&
            committed &&
            creators.some((i) => actual.answers[i]?.startsWith("ok ") === true)
          )
            reach.reach("a conditional creator served beside A's DROP IF EXISTS, then creation");
          if (
            actual.answers.some(
              (answer, i) => answer !== null && !answer.startsWith("ok ") && races[i] === null,
            )
          )
            reach.reach("a refused waiter matched by its refusal in a serial order");
          if (h.waiters.length === 4) reach.reach("four waiters");
          if (actual.cancelledWaiting.size > 0 && servedWaiter)
            reach.reach("a waiter served beside a cancelled one");
          const conditional = h.waiters.findIndex((w) => w.verb === "create u if not exists as");
          if (
            conditional >= 0 &&
            h.after === "add k2 and drop u" &&
            committed &&
            actual.answers[conditional]?.startsWith("ok ") === true
          )
            reach.reach(
              "a conditional CREATE … AS served beside A's change of its source and name",
            );
        }),
        // 400 (was 200, #69 r13): A's replacement of t and its trigger is drawn 1 to 6 times in 200
        // runs, so a shifted stream left a seed with none served.
        { seed, numRuns: 400, examples: EXAMPLES.map((h) => [h]) },
      );
    } finally {
      await pg.close();
    }
    reach.assertReached();
  }, 1_800_000);
