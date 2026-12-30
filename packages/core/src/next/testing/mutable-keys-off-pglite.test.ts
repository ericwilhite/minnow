/**
 * With `keyForwardRetentionMs: 0` changing keys behave as in PostgreSQL.
 *
 * Law: docs, offline sync and rekeying ("How long forwards last"): 0 turns forwarding off. PostgreSQL
 * runs the same random histories as mutable-keys-generated.test.ts, statement for statement: rows,
 * generated columns, what triggers wrote, how many rows a statement changed, and every comparison
 * by every key a row ever had.
 *
 * Two documented differences remain. A reference without ON UPDATE follows its parent, so PostgreSQL
 * gets ON UPDATE CASCADE for it. And one statement may hand a key from row to row, where PostgreSQL
 * may meet the key while another row still has it (23505); PostgreSQL then takes the rows over. Where
 * an upsert hands on another unique value, PostgreSQL runs it again and checks that at the end.
 *
 * Limits: a NOT ENFORCED reference, which PostgreSQL does not move, the batch methods, mergeKey and
 * resolveKey are left to mutable-keys-generated.test.ts, which has a retention of 0 too.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, MUTABLE_KEYS_OFF_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { Param, Result, SqlExecutor } from "../owner/api.js";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { numberOf } from "./mutable-keys-forms.test-support.js";
import {
  Draw,
  History,
  randomTables,
  show,
  type Answer,
  type Step,
} from "./mutable-keys-history.test-support.js";
import { KeyModel, type Logged, type Row, sure } from "./mutable-keys-model.test-support.js";
import { EnginePeer, play, type Asked } from "./mutable-keys-play.test-support.js";
import {
  columnsOf,
  definitions,
  kindOf,
  markOf,
  World,
  type Shaped,
} from "./mutable-keys-world.test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("mutable keys, retention 0", MUTABLE_KEYS_OFF_REACH);
const HISTORIES = 4;

let pg: PGlite;
beforeAll(async () => {
  // Integers, big integers and dates as Minnow returns them.
  pg = await PGlite.create({ parsers: { 20: BigInt, 1082: (value) => value } });
}, 60_000);
afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

const stateOf = (error: unknown): string => {
  const { code } = error as { code?: string };
  if (code === undefined) throw error;
  return code;
};

/** Minnow and PostgreSQL side by side: each answer is Minnow's, once PostgreSQL has given the same. */
class Pair extends EnginePeer {
  #open = false;
  constructor(
    world: World,
    private readonly model: KeyModel,
  ) {
    super(world);
  }
  readonly #postgres = {
    execute: async (sql: string, params: readonly Param[] = []): Promise<Result> => {
      const { affectedRows = 0 } = await pg.query(sql, [...params]);
      return { affectedRows } as Result;
    },
    prepare: (sql: string) =>
      Promise.resolve({
        execute: (params: readonly Param[]) => this.#postgres.execute(sql, params),
        close: () => undefined,
      }),
  };

  override async run(step: Step): Promise<Answer> {
    const answer = await super.run(step);
    if (this.#open) await pg.exec("SAVEPOINT statement");
    const theirs = await step.engine(this.#postgres as unknown as SqlExecutor).then(
      (result): Answer => ({ affected: result?.affectedRows ?? 0 }),
      (error: unknown): Answer => ({ refused: stateOf(error) }),
    );
    if ("refused" in theirs && this.#open) await pg.exec("ROLLBACK TO SAVEPOINT statement");
    const isLate = "refused" in theirs && theirs.refused === "23505" && "affected" in answer;
    if (isLate && step.text.startsWith("INSERT")) {
      expect(answer, step.text).toEqual(await this.#checkedAtTheEnd(step));
      reach.reach("a unique value handed on by an upsert");
    } else if (isLate) {
      expect(/^(UPDATE|MERGE)/.test(step.text), step.text).toBe(true);
      reach.reach("a key handed from row to row");
      await this.#takeOver();
    } else if ("refused" in theirs && "refused" in answer) {
      // Either may name any rule that the statement breaks; the model checks that it is one.
      reach.reach("refused by both");
    } else expect(answer, step.text).toEqual(theirs);
    return answer;
  }
  /** PostgreSQL's answer to an upsert if only its conflict target is checked row by row. */
  async #checkedAtTheEnd(step: Step): Promise<Answer> {
    const [, name, target] = sure(
      /^INSERT INTO (\w+) .* ON CONFLICT \(([^)]*)\) DO UPDATE /su.exec(step.text) ?? undefined,
    );
    const { unique } = sure(this.world.tables.find((table) => table.name === name));
    const check = async (when: string): Promise<void> => {
      for (const column of unique.filter((one) => one !== target)) {
        const key = `${sure(name)}_${column}_key`;
        await pg.exec(
          `ALTER TABLE ${sure(name)} DROP CONSTRAINT ${key}, ADD CONSTRAINT ${key} UNIQUE (${column}) ${when}`,
        );
      }
    };
    if (!this.#open) await pg.exec("BEGIN");
    await check("DEFERRABLE INITIALLY DEFERRED");
    const result = await step.engine(this.#postgres as unknown as SqlExecutor);
    await pg.exec("SET CONSTRAINTS ALL IMMEDIATE");
    await check("");
    if (!this.#open) await pg.exec("COMMIT");
    return { affected: result?.affectedRows ?? 0 };
  }
  async #takeOver(): Promise<void> {
    await pg.exec("SET session_replication_role = replica");
    for (const table of this.world.tables) {
      await pg.exec(`DELETE FROM ${table.name}`);
      const columns = columnsOf(table);
      for (const row of this.model.all(table.name))
        await pg.exec(
          `INSERT INTO ${table.name} (${columns.join(", ")}) VALUES (${columns
            .map((column) => {
              const n = row[column] ?? null;
              return n === null ? "NULL" : kindOf(table, column).literal(n);
            })
            .join(", ")})`,
        );
    }
    await pg.exec("DELETE FROM changes");
    for (const { event, table: name, from, to } of this.model.log) {
      const table = sure(this.world.tables.find((one) => one.name === name));
      const kind = kindOf(table, sure(table.key.at(-1)));
      const text = (n: number | null): string =>
        n === null ? "NULL" : `CAST(CAST(${kind.literal(n)} AS ${kind.sql}) AS TEXT)`;
      await pg.exec(
        `INSERT INTO changes VALUES ('${event}', '${name}', ${text(from)}, ${text(to)})`,
      );
    }
    await pg.exec("SET session_replication_role = origin");
  }
  override async rows(table: Shaped): Promise<readonly Row[]> {
    const { rows } = await pg.query<Record<string, unknown>>(
      `SELECT * FROM ${table.name} ORDER BY n`,
    );
    const theirs = rows.map((row) => {
      const read = Object.fromEntries(
        columnsOf(table).map((column) => [column, numberOf(kindOf(table, column), row[column])]),
      );
      expect(row.mark, `mark of ${show(read)}`).toBe(markOf(table, read));
      return read;
    });
    const ours = await super.rows(table);
    expect(ours, `rows of ${table.name}`).toEqual(theirs);
    return ours;
  }
  override async log(): Promise<readonly Logged[]> {
    const sql = "SELECT event, source, old, new FROM changes";
    const { rows } = await pg.query(sql);
    const ours = (await this.world.db.query(sql)).rows();
    expect(ours.map(show).sort()).toEqual(rows.map(show).sort());
    return super.log();
  }
  override async found(asked: Asked): Promise<readonly number[]> {
    const ours = await super.found(asked);
    const [sql, params] = this.statement(asked);
    const { rows } = await pg.query<{ n: number }>(sql, [...params]);
    const theirs = rows.map(({ n }) => n).sort((a, b) => a - b);
    expect(ours, sql).toEqual(theirs);
    return ours;
  }
  override async transaction(work: () => Promise<void>, commit: boolean): Promise<void> {
    await pg.exec("BEGIN");
    this.#open = true;
    try {
      await super.transaction(work, commit);
    } finally {
      this.#open = false;
      await pg.exec(commit ? "COMMIT" : "ROLLBACK");
    }
  }
  override async savepoint(work: () => Promise<boolean>): Promise<void> {
    await super.savepoint(async () => {
      await pg.exec("SAVEPOINT inner_step");
      const keep = await work();
      if (!keep) await pg.exec("ROLLBACK TO SAVEPOINT inner_step");
      await pg.exec("RELEASE SAVEPOINT inner_step");
      return keep;
    });
  }
}

for (const seed of seedsFor("next-mutable-keys-off", [0x4f01, 0x4f02, 0x4f03, 0x4f04]))
  it(`keys change as in PostgreSQL (seed ${String(seed)})`, async () => {
    for (let k = 0; k < HISTORIES; k++) {
      reach.beginHistory();
      const draw = new Draw(seed * 1000 + k);
      const tables = randomTables(draw).map((table) => ({
        ...table,
        references: table.references.map((one) => ({ ...one, enforced: true })),
      }));
      await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public");
      for (const sql of definitions(tables, true)) await pg.exec(sql);
      const world = await World.open(tables, { seed, retention: 0 });
      try {
        const model = new KeyModel(tables, 0);
        await play(
          draw,
          tables,
          model,
          new Pair(world, model),
          new History(world, model, draw, true),
          { steps: 20, asked: 5 },
          {
            reach: (state) => {
              if ((MUTABLE_KEYS_OFF_REACH as readonly string[]).includes(state))
                reach.reach(state as (typeof MUTABLE_KEYS_OFF_REACH)[number]);
            },
          },
        );
      } finally {
        await world.close();
      }
    }
  });
