/**
 * Each live result reads one committed state, and its plan matches that state's catalog, even when
 * a commit or DDL lands between the queries that started and those that wait for a place.
 *
 * A read-only transaction takes its snapshot at its first statement rather than at `begin(true)`.
 * `LiveRuntime.#plan` must pin it before it plans: a plan lowered at a catalog that a DDL replaces
 * before the run pins fails ("The plan was lowered at catalog version 1, the snapshot is at 4").
 *
 * Law: extensions/live-queries.mdx, "Results of one commit appear together": every result shows one
 * committed state, and two of them may show different commits for a moment.
 */
import { expect, it } from "vitest";
import type { EngineSession } from "../owner/engine.js";
import { setup, until } from "./live-runtime.test-support.js";

const QUERIES = 10;
/** The places that queries nobody has run yet can take. */
const PLACES = 7;

/** The fixture with the first `held` live runs held at a gate the test opens. */
async function gated(held: number) {
  let waiting = 0;
  let open!: () => void;
  const gate = new Promise<void>((resolve) => {
    open = resolve;
  });
  const active = await setup(undefined, (engine) => {
    const openSession = engine.openSession.bind(engine);
    engine.openSession = (clientId, generation, sessionId) => {
      const session: EngineSession = openSession(clientId, generation, sessionId);
      if (clientId !== "live") return session;
      const run = session.run.bind(session);
      session.run = (statement, params, context) => {
        // Runs at once (a lazily pinned session pins here), then holds its first frame, as a
        // read's I/O would: the worker stays busy until the gate opens.
        const started = run(statement, params, context);
        if (waiting >= held) return started;
        waiting++;
        const results = started.results;
        let first = true;
        return {
          ...started,
          results: {
            ...results,
            next: () => {
              if (!first) return results.next();
              first = false;
              return gate.then(() => results.next());
            },
          },
        };
      };
      return session;
    };
  });
  return { active, waiting: () => waiting, open: () => open() };
}

it("gives each query one committed state when a commit lands before the last ones start", async () => {
  const { active, waiting, open } = await gated(PLACES);
  const { client } = active;
  try {
    await client.query("CREATE TABLE t (id integer PRIMARY KEY, v integer)");
    await client.query("INSERT INTO t VALUES (1, 10)");
    const first: Array<number | null> = Array<number | null>(QUERIES).fill(null);
    const last = [...first];
    const errors: Error[] = [];
    const handles = first.map((_, k) =>
      client.subscribeLive("SELECT count(*) AS n FROM t", [], {
        onResult(result) {
          last[k] = Number(result.rows()[0]?.[0]);
          first[k] ??= last[k];
        },
        onError(error) {
          errors.push(error);
        },
      }),
    );
    // The first runs are held: the last three queries have not started.
    await until(() => waiting() >= PLACES);
    await client.query("INSERT INTO t VALUES (2, 20)");
    open();
    await until(() => first.every((n) => n !== null) || errors.length > 0);
    expect(errors).toEqual([]);
    expect(first).toEqual(first.map((_, k) => (k < PLACES ? 1 : 2)));
    await until(() => last.every((n) => n === 2) || errors.length > 0);
    expect(errors).toEqual([]);
    for (const handle of handles) handle.close();
  } finally {
    open();
    await active.close();
  }
}, 60_000);

it("runs each plan at its own catalog when DDL commits before the last ones start", async () => {
  const { active, waiting, open } = await gated(PLACES);
  const { client } = active;
  try {
    await client.query("CREATE TABLE t (id integer PRIMARY KEY, v integer)");
    await client.query("CREATE TABLE other (id integer PRIMARY KEY)");
    await client.query("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)");
    const first: Array<number | null> = Array<number | null>(QUERIES).fill(null);
    const errors: Error[] = [];
    const handles = first.map((_, k) =>
      client.subscribeLive("SELECT count(*) AS n FROM t", [], {
        onResult(result) {
          first[k] ??= Number(result.rows()[0]?.[0]);
        },
        onError(error) {
          errors.push(error);
        },
      }),
    );
    await until(() => waiting() >= PLACES);
    await client.query("DROP TABLE other");
    open();
    await until(() => first.every((n) => n !== null) || errors.length > 0);
    expect(errors.map((error) => error.message)).toEqual([]);
    expect(first).toEqual(Array<number>(QUERIES).fill(3));
    for (const handle of handles) handle.close();
  } finally {
    open();
    await active.close();
  }
}, 60_000);
