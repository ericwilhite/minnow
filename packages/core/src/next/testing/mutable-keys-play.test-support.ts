/**
 * Plays a random history of mutable keys against a peer, the engine or another model, and compares
 * everything both can be asked after each step.
 */
import { expect } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { PreparedStatement, SqlExecutor } from "../owner/api.js";
import {
  Draw,
  History,
  randomTables,
  show,
  target,
  type Answer,
  type Step,
} from "./mutable-keys-history.test-support.js";
import {
  formsFor,
  holding,
  numberOf,
  PLACES,
  type Form,
  type Kind,
} from "./mutable-keys-forms.test-support.js";
import {
  KeyModel,
  keyOf,
  token,
  type Change,
  type Key,
  type Logged,
  type Outcome,
  type Row,
} from "./mutable-keys-model.test-support.js";
import {
  DAY,
  kindOf,
  lastKey,
  Values,
  World,
  type Ending,
  type Shaped,
  type Writing,
} from "./mutable-keys-world.test-support.js";

/** One comparison with a constant, in one place of a statement. */
export interface Asked {
  readonly table: Shaped;
  readonly columns: readonly string[];
  readonly kinds: readonly Kind[];
  readonly form: Form;
  readonly place: string;
  readonly writing: Writing;
  readonly a: Key;
  readonly b: Key;
}

/** Whatever claims to follow the rules. Inside `transaction` every call sees the transaction. */
export interface Peer {
  run(step: Step): Promise<Answer>;
  rows(table: Shaped): Promise<readonly Row[]>;
  log(): Promise<readonly Logged[]>;
  found(asked: Asked): Promise<readonly number[]>;
  /** The rows of each key, by `=` in one kept prepared statement. */
  byKey(table: Shaped, keys: readonly Key[]): Promise<ReadonlyArray<readonly number[]>>;
  resolved(table: Shaped, keys: readonly Key[]): Promise<readonly Key[]>;
  /** Anything else that must hold: no table shows up, no index is wrong. */
  sound(): Promise<void>;
  transaction(work: () => Promise<void>, commit: boolean): Promise<void>;
  savepoint(work: () => Promise<boolean>): Promise<void>;
  /** The committed state, as another connection sees it beside an open transaction. */
  beside(table: Shaped): Promise<readonly Row[]>;
  pass(ms: number): void;
  reopen(ending: Ending, retention: number): Promise<void>;
}

class Undone extends Error {}

export class EnginePeer implements Peer {
  #on: SqlExecutor | null = null;
  #prepared = new Map<string, PreparedStatement>();
  #turn = 0;
  /** The refusal of the last refused step. */
  last: unknown = null;
  constructor(readonly world: World) {}

  /** The open transaction, or either tab. */
  get #executor(): SqlExecutor {
    return this.#on ?? (this.world.tabs[this.#turn++ % 2] as { db: SqlExecutor }).db;
  }
  async run(step: Step): Promise<Answer> {
    try {
      const result = await step.engine(target(this.#executor));
      return { affected: result?.affectedRows ?? 0 };
    } catch (error) {
      const { sqlState } = error as { sqlState?: string };
      if (sqlState === undefined) throw error;
      this.last = error;
      return { refused: sqlState };
    }
  }
  rows(table: Shaped): Promise<readonly Row[]> {
    return this.world.rows(table, this.#executor);
  }
  async log(): Promise<readonly Logged[]> {
    const result = await this.#executor.query<Record<string, string | null>>(
      "SELECT event, source, old, new FROM changes",
    );
    return result.rows().map(({ event, source, old, new: next }) => {
      const table = this.world.tables.find(({ name }) => name === source) as Shaped;
      const read = (value: string | null | undefined): number | null => {
        const kind = kindOf(table, lastKey(table));
        const plain = value ?? null;
        if (plain === null) return null;
        if (kind.name === "integer") return numberOf(kind, Number(plain));
        return numberOf(kind, kind.name === "bigint" ? BigInt(plain) : plain);
      };
      return {
        event: event as Logged["event"],
        table: source as string,
        from: read(old),
        to: read(next),
      };
    });
  }
  found({ table, columns, kinds, form, place, writing, a, b }: Asked): Promise<readonly number[]> {
    const values = new Values(writing);
    const sql = PLACES[place]?.(table.name, columns, (named) =>
      form.sql(named, values.constants(kinds, a, b)),
    ) as string;
    return this.world.found(sql, values.params, this.#executor);
  }
  async byKey(table: Shaped, keys: readonly Key[]): Promise<ReadonlyArray<readonly number[]>> {
    const sql = `SELECT n FROM ${table.name} WHERE ${table.key
      .map((column, at) => `${column} = $${String(at + 1)}`)
      .join(" AND ")}`;
    const params = (key: Key) => key.map((n, at) => kindOf(table, table.key[at] as string).js(n));
    if (this.#on !== null) {
      const all: number[][] = [];
      for (const key of keys) all.push(await this.world.found(sql, params(key), this.#on));
      return all;
    }
    let statement = this.#prepared.get(sql);
    if (statement === undefined) {
      statement = await this.world.db.prepare(sql);
      this.#prepared.set(sql, statement);
    }
    const found = statement;
    return Promise.all(
      keys.map(async (key) =>
        (await found.query<{ n: number }>(params(key))).rows().map(({ n }) => n),
      ),
    );
  }
  async resolved(table: Shaped, keys: readonly Key[]): Promise<readonly Key[]> {
    const on = target(this.#executor);
    const given = keys.map((key) => this.world.input(table, key));
    const [resolved, first] = await Promise.all([
      on.resolveKeys(table.name, given),
      given.length === 0 ? null : on.resolveKey(table.name, given[0] as never),
    ]);
    if (given.length > 0) expect(first, "resolveKey and resolveKeys").toEqual(resolved[0]);
    return resolved.map((key) =>
      (Array.isArray(key) ? key : [key]).map(
        (value, at) => numberOf(kindOf(table, table.key[at] as string), value) as number,
      ),
    );
  }
  async sound(): Promise<void> {
    const { db, tables } = this.world;
    expect(await db.checkIntegrity()).toMatchObject({ ok: true });
    expect(await this.world.listed()).toEqual(
      ["changes", ...tables.map(({ name }) => name)].sort(),
    );
  }
  async transaction(work: () => Promise<void>, commit: boolean): Promise<void> {
    await this.world.db
      .transaction(async (tx) => {
        this.#on = tx;
        await work();
        if (!commit) throw new Undone();
      })
      .catch((error: unknown) => {
        if (!(error instanceof Undone)) throw error;
      })
      .finally(() => {
        this.#on = null;
      });
  }
  async savepoint(work: () => Promise<boolean>): Promise<void> {
    await this.#on?.execute("SAVEPOINT inner_step");
    const keep = await work();
    if (!keep) await this.#on?.execute("ROLLBACK TO SAVEPOINT inner_step");
    await this.#on?.execute("RELEASE SAVEPOINT inner_step");
  }
  beside(table: Shaped): Promise<readonly Row[]> {
    return this.world.rows(table, (this.world.tabs[1] as { db: MinnowDatabaseClient }).db);
  }
  pass(ms: number): void {
    this.world.pass(ms);
  }
  async reopen(ending: Ending, retention: number): Promise<void> {
    this.#prepared.clear();
    await this.world.reopen(ending, retention);
  }
}

/** Another model as the peer: a wrong design must fail the comparison (mutable-keys-designs.test.ts). */
export class ModelPeer implements Peer {
  #committed: ReturnType<KeyModel["save"]> | null = null;
  constructor(readonly model: KeyModel) {}
  run(step: Step): Promise<Answer> {
    const outcome = step.model(this.model);
    if ("affected" in outcome) return Promise.resolve(outcome);
    return Promise.resolve({ refused: [...outcome.refused][0] as string });
  }
  rows({ name }: Shaped): Promise<readonly Row[]> {
    return Promise.resolve(byNumber(this.model.all(name)));
  }
  log(): Promise<readonly Logged[]> {
    return Promise.resolve(this.model.log);
  }
  found(asked: Asked): Promise<readonly number[]> {
    return Promise.resolve(expected(this.model, asked));
  }
  byKey(table: Shaped, keys: readonly Key[]): Promise<ReadonlyArray<readonly number[]>> {
    return Promise.resolve(keys.map((key) => rowsAt(this.model, table, key)));
  }
  resolved({ name }: Shaped, keys: readonly Key[]): Promise<readonly Key[]> {
    return Promise.resolve(keys.map((key) => this.model.current(name, key)));
  }
  sound(): Promise<void> {
    return Promise.resolve();
  }
  async transaction(work: () => Promise<void>, commit: boolean): Promise<void> {
    this.#committed = this.model.save();
    await work();
    if (!commit) this.undo(this.#committed);
    this.#committed = null;
  }
  async savepoint(work: () => Promise<boolean>): Promise<void> {
    const saved = this.model.save();
    if (!(await work())) this.undo(saved);
  }
  protected undo(saved: ReturnType<KeyModel["save"]>): void {
    this.model.restore(saved);
  }
  beside({ name }: Shaped): Promise<readonly Row[]> {
    const rows = this.#committed?.rows.find(([one]) => one === name)?.[1];
    return Promise.resolve(byNumber([...(rows?.values() ?? [])]));
  }
  pass(ms: number): void {
    this.model.now += ms;
  }
  reopen(_ending: Ending, retention: number): Promise<void> {
    this.model.retention = retention;
    return Promise.resolve();
  }
}

const byNumber = (rows: readonly Row[]): Row[] =>
  [...rows].sort((a, b) => (a.n as number) - (b.n as number));
const rowsAt = (model: KeyModel, table: Shaped, key: Key): number[] =>
  model
    .all(table.name)
    .filter(
      (row) =>
        token(keyOf(row, table.key) as Key) === token(model.compared(table.name, table.key, key)),
    )
    .map((row) => row.n as number);
export const expected = (model: KeyModel, { table, columns, form, a, b }: Asked): number[] =>
  holding(
    model.all(table.name),
    columns,
    form,
    model.compared(table.name, columns, a),
    model.compared(table.name, columns, b),
  )
    .map((row) => row.n as number)
    .sort((x, y) => x - y);

export interface Told {
  /** What entered the history, for a campaign's declared reach. */
  readonly reach: (state: string) => void;
  /** After each committed step: the keys it retired, in order. */
  readonly committed?: (changes: readonly Change[]) => Promise<void>;
}
export interface Play {
  readonly steps: number;
  /** Comparisons asked for after each step, beside the one by every known key. */
  readonly asked: number;
}

/** Fails with the whole history in the message where the peer and the model differ. */
export async function play(
  draw: Draw,
  tables: readonly Shaped[],
  model: KeyModel,
  peer: Peer,
  history: History,
  { steps, asked }: Play,
  { reach, committed }: Told,
): Promise<void> {
  const told: string[] = [tables.map((table) => show(described(table))).join("\n")];
  const label = (what: string): string => `${what}, after\n${told.join("\n")}`;
  const agree = (step: Step, outcome: Outcome, answer: Answer): void => {
    if ("refused" in outcome) {
      const allowed = [...outcome.refused];
      expect("refused" in answer ? answer.refused : "accepted", label(step.text)).toBeOneOf(
        allowed,
      );
      for (const state of allowed) reach(`refused ${state}`);
    } else {
      expect(answer, label(step.text)).toEqual(outcome);
      for (const state of step.reaches) reach(state);
    }
  };
  const run = async (step: Step): Promise<boolean> => {
    told.push(step.text);
    const outcome = step.model(model);
    if ("refused" in outcome) told.push(`  refused: ${[...outcome.refused].join(" ")}`);
    agree(step, outcome, await peer.run(step));
    return "affected" in outcome;
  };
  const compare = async (count: number): Promise<void> => {
    for (const table of tables) {
      expect(await peer.rows(table), label(`rows of ${table.name}`)).toEqual(
        byNumber(model.all(table.name)),
      );
      const keys = history.keys(table);
      const resolved = await peer.resolved(table, keys);
      expect(
        keys.map((key, at) => `${token(key)} -> ${token(resolved[at] as Key)}`),
        label(`resolveKeys of ${table.name}`),
      ).toEqual(keys.map((key) => `${token(key)} -> ${token(model.current(table.name, key))}`));
      expect(await peer.byKey(table, keys), label(`${table.name} by ${show(keys)}`)).toEqual(
        keys.map((key) => rowsAt(model, table, key)),
      );
      for (const key of keys) entered(table, key);
    }
    for (let k = 0; k < count; k++) {
      const table = draw.one(tables);
      const picked = history.pick(table);
      const question: Asked = {
        table,
        ...picked,
        form: draw.one(formsFor(picked.columns)),
        place: draw.one(Object.keys(PLACES)),
        writing: draw.one(["literals", "parameters", "casts", "negated"]),
      };
      const answer = expected(model, question);
      expect(await peer.found(question), label(asking(question))).toEqual(answer);
      const { columns, a, b, form, place } = question;
      const old = [a, b].map(
        (key) => token(model.compared(table.name, columns, key)) !== token(key),
      );
      if (old[0] === true && model.retention > 0) {
        reach(`${form.name} by a retired key`);
        reach(`${place} by a retired key`);
      }
      if (old[0] !== old[1]) reach("a list of retired and other keys");
    }
  };
  const entered = (table: Shaped, key: Key): void => {
    const forward = model.retired(table.name, key);
    if (forward === null) {
      if (model.forwards.get(table.name)?.has(token(key)) === true) reach("expired key asked for");
      return;
    }
    const row = model
      .all(table.name)
      .find((one) => token(keyOf(one, table.key) as Key) === token(model.current(table.name, key)));
    reach(row === undefined ? "forward whose row was deleted" : "forward to a live row");
  };

  for (const step of history.start()) await run(step);
  model.changes = [];
  for (let at = 0; at < steps; at++) {
    const dice = draw.below(100);
    if (dice < 8 && model.retention > 0) {
      // No sum of these is one retention: nothing expires in the same moment it is asked for.
      const ms = draw.one([0.3, 0.45, 1.1]) * model.retention;
      told.push(`${String(ms / DAY)} days pass`);
      model.now += ms;
      peer.pass(ms);
      reach("time passed");
    } else if (dice < 14) {
      const ending = draw.one(["close", "kill", "power loss"] as const);
      const retention =
        model.retention === 0 || draw.chance(0.6)
          ? model.retention
          : draw.one([1, 5, 10, 20]) * DAY;
      told.push(`reopened after ${ending}, retention ${String(retention / DAY)} days`);
      if (retention !== model.retention) reach("retention changed");
      model.retention = retention;
      await peer.reopen(ending, retention);
      reach(ending);
    } else if (dice < 26) {
      const commit = draw.chance(0.65);
      told.push("BEGIN");
      const before = model.save();
      await peer.transaction(async () => {
        for (let inner = 1 + draw.below(4); inner > 0; inner--)
          await peer.savepoint(async () => {
            const saved = model.save();
            const accepted = await run(history.next(true));
            const keep = accepted && draw.chance(0.8);
            if (accepted) await compare(1);
            if (!keep) {
              told.push("ROLLBACK TO the statement's savepoint");
              model.restore(saved);
              reach(accepted ? "savepoint undone" : "refusal undone in a transaction");
            }
            return keep;
          });
        await compare(2);
        for (const table of tables) {
          const rows = before.rows.find(([name]) => name === table.name)?.[1].values() ?? [];
          expect(await peer.beside(table), label(`${table.name} beside the transaction`)).toEqual(
            byNumber([...rows]),
          );
        }
      }, commit);
      told.push(commit ? "COMMIT" : "ROLLBACK");
      if (!commit) model.restore(before);
      reach(commit ? "transaction committed" : "transaction rolled back");
    } else await run(history.next());
    const changes = model.changes;
    model.changes = [];
    if (changes.length > 1) reach("several keys retired in one commit");
    await committed?.(changes);
    await compare(asked);
    expect((await peer.log()).map(show).sort(), label("what the triggers wrote")).toEqual(
      model.log.map(show).sort(),
    );
    await peer.sound();
  }
}

const described = ({ name, key, references, unique, kinds, logged }: Shaped): unknown => ({
  name,
  key,
  kinds: Object.fromEntries(Object.entries(kinds).map(([column, kind]) => [column, kind.name])),
  references,
  unique,
  logged,
});
const asking = ({ table, columns, form, place, writing, a, b }: Asked): string =>
  `${table.name}: ${form.name} of ${columns.join(", ")} with ${show(a)}, ${show(b)} (${place}, ${writing})`;

export { randomTables };
