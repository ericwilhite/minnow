/**
 * One PGlite for a file's tests, which no test can touch once it has ended.
 *
 * Vitest ends a test at its time limit by starting the next one: the body of the first runs on,
 * beside it. Over one shared PGlite it goes on dropping and filling the tables the next test
 * reads, and over the file's own module state it changes what the next test measures, so one slow
 * test fails the ones after it with errors that say nothing about them.
 *
 * Here `pg` belongs to the test whose body uses it. After the test's end its every use throws, so
 * a body left running stops at its next statement, runs its own `finally` blocks, and the next
 * test starts once it has (or after `STOP_MS`, when it is stuck elsewhere: `pg` still refuses
 * it). A test that failed also leaves its database behind: the next one gets a new one.
 */
import { AsyncLocalStorage } from "node:async_hooks";
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeEach, it as test } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";

/** How long the next test waits for the body of one that ran into its limit. */
const STOP_MS = 30_000;

/** A test's body, while it runs and after. */
interface Run {
  readonly pg: PGlite;
  readonly name: string;
  ended: boolean;
  /** Settles when the body has, however it went. */
  body: Promise<void>;
}

type Body = () => Promise<void>;
type Declare = (name: string, body: Body, timeout?: number) => void;

export interface OwnPglite {
  readonly pg: PGlite;
  /** Vitest's `it`, for the tests that use `pg`. */
  readonly it: Declare & {
    readonly each: <T>(
      table: readonly T[],
    ) => (name: string, body: (row: T) => Promise<void>, timeout?: number) => void;
    readonly fails: Declare;
  };
}

/** A test's own limit, never below what CI grants every other test. */
function least(limit: number | undefined): number | undefined {
  return limit === undefined ? undefined : heavyTestTimeout(limit);
}

/** `prepare` fills each new database; `timeout` bounds starting and filling one. */
export function ownPglite(
  prepare: (pg: PGlite) => Promise<void> = async () => undefined,
  timeout = 60_000,
): OwnPglite {
  const runs = new AsyncLocalStorage<Run>();
  let shared: PGlite | null = null;
  let current: Run | null = null;

  beforeEach(async ({ task }) => {
    if (shared === null) {
      const fresh = new PGlite();
      await fresh.waitReady;
      await prepare(fresh);
      shared = fresh;
    }
    current = { pg: shared, name: task.name, ended: false, body: Promise.resolve() };
  }, timeout);

  afterEach(async ({ task }) => {
    const run = current;
    if (run === null) return;
    current = null;
    run.ended = true;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const stuck = new Promise<void>((resolve) => {
      timer = setTimeout(resolve, STOP_MS);
    });
    await Promise.race([run.body, stuck]);
    clearTimeout(timer);
    if (task.result?.state !== "fail") return;
    // Not awaited: a statement still running in it would hold the next test.
    shared = null;
    void run.pg.close().catch(() => undefined);
  }, STOP_MS + 10_000);

  afterAll(async () => {
    await shared?.close();
  });

  const own = (body: Body): Promise<void> => {
    const run = current;
    if (run === null) throw new Error("A test of ownPglite started without its hooks");
    const work = runs.run(run, body);
    run.body = work.catch(() => undefined);
    return work;
  };

  const pg = new Proxy({} as PGlite, {
    get(_, property) {
      const run = runs.getStore();
      if (run === undefined) throw new Error("pg is used outside of a test declared by its `it`");
      if (run.ended) throw new Error(`"${run.name}" has ended: it may not use pg any more`);
      const value: unknown = Reflect.get(run.pg, property, run.pg);
      return typeof value === "function" ? (value.bind(run.pg) as unknown) : value;
    },
  });

  return {
    pg,
    it: Object.assign<Declare, Pick<OwnPglite["it"], "each" | "fails">>(
      (name, body, limit) => {
        test(name, () => own(body), least(limit));
      },
      {
        each: (table) => (name, body, limit) => {
          test.each([...table])(name, (row) => own(() => body(row)), least(limit));
        },
        fails: (name, body, limit) => {
          test.fails(name, () => own(body), least(limit));
        },
      },
    ),
  };
}
