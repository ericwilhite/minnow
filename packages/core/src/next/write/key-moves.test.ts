/**
 * Stored key forwards against a model of the documented rules (docs: sql/changing-keys): an old
 * key leads to the row that held it, through later rekeys, swaps and shifts; a retired key is
 * refused; nothing undone is left; and all of it survives a flush, a crash and a reopen.
 */
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import type { TableInput } from "../access/catalog.js";
import {
  ForeignKeyViolationError,
  UniqueViolationError,
  type Statement,
} from "../access/modify.js";
import type { KeyVector } from "../access/key-changes.js";
import type { WriteTransaction } from "../access/write-path.js";
import { exportSnapshot } from "./snapshot-capture.js";
import { loadSnapshot } from "./snapshot-load.js";
import { snapshotTestTarget } from "./snapshot-test-support.js";
import { createReach, WRITE_KEY_MOVES_STATES } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { KEY_FORWARDS_TABLE_ID } from "../access/key-forwards.js";
import { StoreCorruptionError } from "../storage-errors.js";
import type { PhysicalType } from "../types.js";
import type { FlatVector } from "../vector/vector.js";
import type { WritePathImpl } from "./engine.js";
import { eachKey, forwardsAt, keyRef } from "./key-forwards.js";
import type { StatementImpl } from "./transaction.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locatedRowsOf,
  locators,
  rowsOf,
  rules,
  stored,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

const DAY = 86_400_000;

/** How a model key is stored. */
interface KeyKind {
  readonly type: PhysicalType;
  vector(keys: ReadonlyArray<number | null>): FlatVector;
  read(value: unknown): number | null;
}
const INTEGERS: KeyKind = {
  type: INT,
  vector: (keys) => ints(keys),
  read: (value) => value as number | null,
};
/** Long enough for a digest, and alike up to the end. */
const LONG_TEXTS: KeyKind = {
  type: TEXT,
  vector: (keys) => texts(keys.map((key) => (key === null ? null : "k".repeat(300) + String(key)))),
  read: (value) => (value === null ? null : Number((value as string).slice(300))),
};

async function create(path: WritePathImpl, input: TableInput): Promise<number> {
  let id = 0;
  await autocommit(path, async (statement) => {
    id = (await statement.changeCatalog({ kind: "createTable", table: input })).id ?? 0;
  });
  return id;
}

/** The current key of `key`, or `key` itself. */
async function resolved(
  path: WritePathImpl,
  kind: KeyKind,
  table: number,
  keys: readonly number[],
  now: number,
): Promise<number[]> {
  const view = path.pin();
  try {
    const forwards = forwardsAt(view);
    const found = forwards.any
      ? await forwards.resolve({ id: table }, [kind.vector(keys)], null, keys.length, now)
      : undefined;
    return keys.map((key, row) => {
      const current = found?.get(row)?.[0];
      if (current === undefined) return key;
      if (current.form !== "flat") throw new Error("one flat row");
      return kind.read(plain(current));
    }) as number[];
  } finally {
    view.release();
  }
}

function plain(vector: FlatVector): unknown {
  if (vector.data.layout === "i32") return vector.data.values[0];
  if (vector.data.layout === "varlen")
    return new TextDecoder().decode(
      vector.data.bytes.subarray(vector.data.offsets[0], vector.data.offsets[1]),
    );
  throw new Error(vector.data.layout);
}

async function rekey(
  statement: Statement,
  kind: KeyKind,
  table: number,
  moves: ReadonlyArray<readonly [number, number]>,
): Promise<void> {
  const rows = await locatedRowsOf(statement.view, table);
  const at = new Map(rows.map((row) => [kind.read(row.values[0]), row.locator]));
  const id = statement.catalog.table(table)?.columns[0]?.id ?? 0;
  await statement.table(table, { assigned: [id] }).update(
    batch(
      locators(
        moves.map(([from]) => at.get(from) ?? NaN),
        table,
      ),
      kind.vector(moves.map(([, to]) => to)),
    ),
    null,
  );
}

const reach = createReach("key moves", WRITE_KEY_MOVES_STATES);

interface Forward {
  readonly from: number;
  to: number;
  readonly expires: number;
}
interface Notice {
  readonly from: number;
  readonly to: number;
}
interface KeptNotice extends Notice {
  readonly expires: number;
}
class Model {
  /** Key by row (`n` of the row). */
  rows = new Map<number, number>();
  forwards: Forward[] = [];
  /** References by child row. */
  children = new Map<number, number | null>();
  /** The same for the rows of the key that is not enforced. */
  loose = new Map<number, number | null>();
  notices: KeptNotice[] = [];
  copy(): Model {
    const copy = new Model();
    copy.rows = new Map(this.rows);
    copy.forwards = this.forwards.map((forward) => ({ ...forward }));
    copy.children = new Map(this.children);
    copy.loose = new Map(this.loose);
    copy.notices = [...this.notices];
    return copy;
  }
  keys(): Set<number> {
    return new Set(this.rows.values());
  }
  resolve(key: number, now: number): number {
    return this.forwards.find((f) => f.from === key && f.expires > now)?.to ?? key;
  }
  /** False when the statement is refused. */
  insert(rows: ReadonlyArray<readonly [number, number]>, now: number, follows: boolean): boolean {
    const keys = this.keys();
    for (const [, key] of rows) {
      if (keys.has(key) || (follows && this.resolve(key, now) !== key)) return false;
      keys.add(key);
    }
    for (const [n, key] of rows) this.rows.set(n, key);
    this.free();
    return true;
  }
  rekey(
    moves: ReadonlyArray<readonly [number, number]>,
    now: number,
    retentionMs: number,
  ): boolean {
    const to = new Map(moves);
    const rows = new Map([...this.rows].map(([n, key]) => [n, to.get(key) ?? key]));
    if (new Set(rows.values()).size < rows.size) return false;
    const changed = moves.filter(([from, next]) => from !== next);
    if (retentionMs > 0 && changed.some(([, key]) => this.resolve(key, now) !== key)) return false;
    const names = new Map(changed);
    for (const forward of this.forwards) forward.to = names.get(forward.to) ?? forward.to;
    for (const references of [this.children, this.loose])
      for (const [child, ref] of references)
        if (ref !== null) references.set(child, names.get(ref) ?? ref);
    this.rows = rows;
    const live = this.keys();
    this.free();
    if (retentionMs > 0)
      for (const [from, next] of changed)
        if (!live.has(from)) {
          this.forwards = this.forwards.filter((forward) => forward.from !== from);
          this.forwards.push({ from, to: next, expires: now + retentionMs });
          this.notices.push({ from, to: next, expires: now + retentionMs });
        }
    return true;
  }
  /** No forward leads away from a key a row holds. */
  free(): void {
    const live = this.keys();
    this.forwards = this.forwards.filter(({ from }) => !live.has(from));
  }
}

type Step =
  | { readonly kind: "insert"; readonly keys: readonly number[] }
  | { readonly kind: "delete"; readonly key: number }
  | { readonly kind: "rekey"; readonly moves: ReadonlyArray<readonly [number, number]> }
  | { readonly kind: "shuffle"; readonly by: number }
  | {
      readonly kind: "child";
      readonly refs: ReadonlyArray<number | null>;
      readonly enforced: boolean;
    }
  | { readonly kind: "savepoint" }
  | { readonly kind: "rollbackTo" };
type Op =
  | { readonly kind: "transaction"; readonly steps: readonly Step[]; readonly commit: boolean }
  | { readonly kind: "wait"; readonly ms: number }
  | { readonly kind: "reopen"; readonly retentionMs: number; readonly crash: boolean }
  | { readonly kind: "compact" }
  | { readonly kind: "copy" };

const KEYS = 9;
const key = fc.integer({ min: 1, max: KEYS });
const step: fc.Arbitrary<Step> = fc.oneof(
  {
    weight: 3,
    arbitrary: fc.record({
      kind: fc.constant("insert" as const),
      keys: fc.uniqueArray(key, { minLength: 1, maxLength: 4 }),
    }),
  },
  { weight: 2, arbitrary: fc.record({ kind: fc.constant("delete" as const), key }) },
  {
    weight: 5,
    arbitrary: fc.record({
      kind: fc.constant("rekey" as const),
      moves: fc.uniqueArray(fc.tuple(key, key), {
        minLength: 1,
        maxLength: 4,
        selector: ([from]) => from,
      }),
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("shuffle" as const),
      by: fc.integer({ min: 1, max: 3 }),
    }),
  },
  {
    weight: 3,
    arbitrary: fc.record({
      kind: fc.constant("child" as const),
      enforced: fc.boolean(),
      refs: fc.array(fc.option(key), { minLength: 1, maxLength: 3 }),
    }),
  },
  { weight: 2, arbitrary: fc.record({ kind: fc.constant("savepoint" as const) }) },
  { weight: 2, arbitrary: fc.record({ kind: fc.constant("rollbackTo" as const) }) },
);
const op: fc.Arbitrary<Op> = fc.oneof(
  {
    weight: 10,
    arbitrary: fc.record({
      kind: fc.constant("transaction" as const),
      steps: fc.array(step, { minLength: 1, maxLength: 6 }),
      commit: fc.integer({ min: 0, max: 5 }).map((n) => n > 0),
    }),
  },
  {
    weight: 2,
    arbitrary: fc.record({
      kind: fc.constant("wait" as const),
      ms: fc.constantFrom(DAY / 2, DAY, 2 * DAY),
    }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      kind: fc.constant("reopen" as const),
      retentionMs: fc.constantFrom(DAY, DAY, 2 * DAY, 0),
      crash: fc.boolean(),
    }),
  },
  { weight: 1, arbitrary: fc.record({ kind: fc.constant("compact" as const) }) },
  { weight: 1, arbitrary: fc.record({ kind: fc.constant("copy" as const) }) },
);

class World {
  harness = new Harness("strict", "sim", 8);
  path!: WritePathImpl;
  parent = 0;
  child = 0;
  loose = 0;
  model = new Model();
  now = 1_700_000_000_000;
  retentionMs = DAY;
  #next = 1;

  constructor(readonly kind: KeyKind) {}

  async open(): Promise<void> {
    this.#forwarding();
    this.path = await this.harness.open();
    this.parent = await create(
      this.path,
      tableInput("p", [column("id", this.kind.type, false), column("n", INT)]),
    );
    this.child = await this.#createChild("c", true);
    this.loose = await this.#createChild("l", false);
  }

  #createChild(name: string, enforced: boolean): Promise<number> {
    return create(
      this.path,
      tableInput(name, [column("id", INT, false), column("p", this.kind.type)], {
        foreignKeys: [
          {
            name: "fk",
            columns: [1],
            parentTableId: this.parent,
            parentIndexId: "primary",
            onDelete: "setNull",
            enforced,
          },
        ],
      }),
    );
  }

  #forwarding(): void {
    this.harness.keyForwarding = { now: () => this.now, retentionMs: this.retentionMs };
  }

  async run(op: Op): Promise<void> {
    if (op.kind === "wait") this.now += op.ms;
    else if (op.kind === "compact") await this.path.compact();
    else if (op.kind === "copy") await this.#copy();
    else if (op.kind === "reopen") {
      this.retentionMs = op.retentionMs;
      this.#forwarding();
      this.path = op.crash ? await this.harness.crash() : await this.harness.reopen();
      reach.reach(op.crash ? "crash" : "reopen");
    } else await this.#transaction(op.steps, op.commit);
  }

  /** Goes on in another database, loaded from an export of this one. */
  async #copy(): Promise<void> {
    const parts: Uint8Array[] = [];
    const budget = { allocate: () => true, free: () => undefined };
    const sink = { write: (bytes: Uint8Array) => void parts.push(bytes.slice()) };
    await exportSnapshot(this.path, new Uint8Array(16), sink, budget);
    await this.harness.close();
    this.harness = new Harness("strict", "sim", 8);
    this.#forwarding();
    const bytes = Uint8Array.from(parts.flatMap((part) => [...part]));
    await loadSnapshot(
      {
        byteLength: bytes.length,
        readInto: (offset, into) => {
          into.set(bytes.subarray(offset, offset + into.length));
          return Promise.resolve();
        },
      },
      () => snapshotTestTarget(this.harness),
      this.harness.governor,
    );
    this.path = await this.harness.open();
    reach.reach("export and import");
  }

  async #transaction(steps: readonly Step[], commit: boolean): Promise<void> {
    const before = this.model.copy();
    const tx = await this.path.begin();
    let savepoint: { readonly at: ReturnType<WriteTransaction["savepoint"]>; model: Model } | null =
      null;
    for (const step of steps) {
      if (step.kind === "savepoint") savepoint = { at: tx.savepoint(), model: this.model.copy() };
      else if (step.kind === "rollbackTo") {
        if (savepoint === null) continue;
        tx.rollbackTo(savepoint.at);
        this.model = savepoint.model.copy();
        reach.reach("savepoint rollback");
      } else await this.#step(tx, step);
    }
    if (commit) await stored(this.path, await tx.commit(null));
    else {
      tx.rollback();
      this.model = before;
    }
  }

  async #step(tx: WriteTransaction, step: Step): Promise<void> {
    const model = this.model.copy();
    const statement = tx.statement({ rules });
    const taken = await this.#apply(statement, step, model).then(
      async (accepted) => {
        if (accepted) await statement.end();
        else {
          await expect(statement.end()).rejects.toThrow(
            step.kind === "child" ? ForeignKeyViolationError : UniqueViolationError,
          );
          statement.rollback();
        }
        return accepted;
      },
      (error: unknown) => {
        statement.rollback();
        if (!(error instanceof UniqueViolationError)) throw error;
        reach.reach("retired key refused");
        return null;
      },
    );
    // A refusal in the call is of a retired key; one the model does not know is a defect.
    if (taken === null) expect(this.#accepts(step)).toBe(false);
    if (taken === true) this.model = model;
  }

  #accepts(step: Step): boolean {
    const model = this.model.copy();
    if (step.kind === "insert")
      return model.insert(
        step.keys.map((k, n) => [-1 - n, k]),
        this.now,
        this.retentionMs > 0,
      );
    const moves = this.#moves(step);
    return moves === null || model.rekey(moves, this.now, this.retentionMs);
  }

  #moves(step: Step): ReadonlyArray<readonly [number, number]> | null {
    const live = this.model.keys();
    if (step.kind === "rekey") return step.moves.filter(([from]) => live.has(from));
    if (step.kind !== "shuffle") return null;
    // Every row takes another row's key.
    const keys = [...live].sort((a, b) => a - b);
    return keys.map((from, k) => [from, keys[(k + step.by) % keys.length] ?? 0]);
  }

  /** Runs the step in the statement, and in the model; false when `end` must refuse it. */
  async #apply(statement: Statement, step: Step, model: Model): Promise<boolean> {
    const { kind, parent } = this;
    if (step.kind === "insert") {
      const rows = step.keys.map((k) => [this.#next++, k] as const);
      const accepted = model.insert(rows, this.now, this.retentionMs > 0);
      await statement
        .table(parent)
        .insert(batch(kind.vector(rows.map(([, k]) => k)), ints(rows.map(([n]) => n))), null);
      return accepted;
    }
    if (step.kind === "child") {
      const rows = step.refs.map((ref) => [this.#next++, ref] as const);
      let accepted = true;
      await statement
        .table(step.enforced ? this.child : this.loose)
        .insert(batch(ints(rows.map(([n]) => n)), kind.vector(rows.map(([, ref]) => ref))), null);
      for (const [n, ref] of rows) {
        const current = ref === null || this.retentionMs === 0 ? ref : model.resolve(ref, this.now);
        if (current !== ref) reach.reach("reference followed");
        (step.enforced ? model.children : model.loose).set(n, current);
        accepted &&= !step.enforced || current === null || model.keys().has(current);
      }
      return accepted;
    }
    if (step.kind === "delete") {
      const row = [...model.rows].find(([, k]) => k === step.key);
      if (row === undefined) return true;
      const rows = await locatedRowsOf(statement.view, parent);
      const at = rows.find(({ values }) => kind.read(values[0]) === step.key);
      await statement.table(parent).delete(batch(locators([at?.locator ?? NaN], parent)), null);
      if (model.forwards.some(({ to }) => to === step.key)) reach.reach("row of a forward deleted");
      model.rows.delete(row[0]);
      for (const [n, ref] of model.children) if (ref === step.key) model.children.set(n, null);
      return true;
    }
    const moves = this.#moves(step) ?? [];
    if (moves.length === 0) return true;
    if (step.kind === "shuffle" && moves.length > 1) reach.reach("swap");
    if (moves.some(([from]) => model.forwards.some(({ to }) => to === from))) reach.reach("chain");
    const names = new Map(moves);
    if ([...model.loose.values()].some((ref) => ref !== null && (names.get(ref) ?? ref) !== ref))
      reach.reach("unchecked reference moved");
    const accepted = model.rekey(moves, this.now, this.retentionMs);
    await rekey(statement, kind, parent, moves);
    return accepted;
  }

  async check(): Promise<void> {
    const { model, path, kind } = this;
    const view = path.pin();
    try {
      const rows = await rowsOf(view, this.parent);
      expect(new Map(rows.map(([k, n]) => [n, kind.read(k)]))).toEqual(model.rows);
      for (const [table, references] of [
        [this.child, model.children],
        [this.loose, model.loose],
      ] as const) {
        const children = await rowsOf(view, table);
        expect(new Map(children.map(([n, ref]) => [n, kind.read(ref)]))).toEqual(references);
      }
      const keys = model.keys();
      if ([...model.loose.values()].some((ref) => ref !== null && !keys.has(ref)))
        reach.reach("unchecked reference without a row");
      const forwards = forwardsAt(view);
      if (forwards.any) {
        const held: Uint8Array[] = [];
        const keys = [...model.keys()];
        eachKey([kind.vector(keys)], null, keys.length, (_, k) => held.push(k.slice()));
        // A stored forward away from a live key would name two rows once it is read.
        expect((await forwards.from(this.parent, held)).filter((f) => f !== null)).toEqual([]);
      }
    } finally {
      view.release();
    }
    const all = Array.from({ length: KEYS }, (_, k) => k + 1);
    expect(await resolved(path, kind, this.parent, all, this.now)).toEqual(
      all.map((k) => model.resolve(k, this.now)),
    );
    if (all.some((k) => model.resolve(k, this.now) !== k)) reach.reach("old key resolved");
    if (model.forwards.some(({ expires }) => expires <= this.now)) reach.reach("expired");
    await this.#checkNotices();
    const report = await path.checkIntegrity();
    expect(report.issues).toEqual([]);
    expect(report.checkedTables).toBe(3);
  }

  /**
   * The changes after each ordinal: all of them, or a gap that says it lost some, and all after it.
   * Nothing is lost that is newer than each change whose old key expired or was taken again.
   */
  async #checkNotices(): Promise<void> {
    const { model, path, kind } = this;
    const view = path.pin();
    try {
      const last = await path.keyChanges.last(view);
      expect(last).toBeGreaterThanOrEqual(model.notices.length > 0 ? 1 : 0);
      const seen: Notice[] = [];
      let ordinal = 0;
      let gap = false;
      for (;;) {
        const page = await path.keyChanges.after(view, ordinal, { maxBytes: 1 });
        gap ||= page.gap;
        for (const run of page.runs) {
          expect(run.table).toBe("p");
          expect(run.count).toBe(1);
          expect(run.ordinals?.[0]).toBeGreaterThan(ordinal);
          const value = ([key]: readonly KeyVector[]) =>
            key === undefined ? null : kind.read(plain({ ...key, type: kind.type }));
          seen.push({ from: value(run.from), to: value(run.to) } as Notice);
        }
        ordinal = page.through;
        if (!page.more) break;
      }
      expect(ordinal).toBe(last);
      const told = model.notices.map(({ from, to }) => ({ from, to }));
      expect(seen).toEqual(told.slice(told.length - seen.length));
      if (!gap) expect(seen.length).toBe(told.length);
      else {
        const kept = model.notices.map(
          ({ from, expires }) =>
            expires > this.now &&
            model.forwards.some((each) => each.from === from && each.expires === expires),
        );
        expect(seen.length).toBeGreaterThanOrEqual(told.length - 1 - kept.lastIndexOf(false));
        reach.reach("changes lost");
        if (seen.length > 0) reach.reach("changes after lost ones");
      }
    } finally {
      view.release();
    }
  }
}

describe("key forwards", () => {
  for (const [name, kind] of [
    ["integers", INTEGERS],
    ["digested texts", LONG_TEXTS],
  ] as const)
    for (const seed of seedsFor("next-write-key-moves", [0x5e1, 0x5e2, 0x5e3]))
      it(`match the model (${name}, seed ${String(seed)})`, async () => {
        await fc.assert(
          fc.asyncProperty(fc.array(op, { minLength: 4, maxLength: 24 }), async (ops) => {
            reach.beginHistory();
            const world = new World(kind);
            await world.open();
            try {
              for (const each of ops) {
                await world.run(each);
                await world.check();
              }
            } finally {
              await world.harness.close();
            }
          }),
          { seed, numRuns: 12, endOnFailure: false },
        );
      }, 60_000);

  it("reaches every declared state", () => {
    reach.assertReached();
  });

  it("a large batch finds a retired key that is stored by its digest", async () => {
    const harness = new Harness();
    harness.keyForwarding = { now: () => 0, retentionMs: DAY };
    try {
      const path = await harness.open();
      const table = await create(path, tableInput("p", [column("id", TEXT, false)]));
      const long = "k".repeat(300);
      const insert = (keys: readonly string[]) =>
        autocommit(path, (statement) => statement.table(table).insert(batch(texts(keys)), null));
      await insert([long]);
      await autocommit(path, async (statement) => {
        const [row] = await locatedRowsOf(statement.view, table);
        const id = statement.catalog.table(table)?.columns[0]?.id ?? 0;
        await statement
          .table(table, { assigned: [id] })
          .update(batch(locators([row?.locator ?? NaN], table), texts(["short"])), null);
      });
      const others = Array.from({ length: 99 }, (_, k) => String(k));
      await expect(insert([...others, long])).rejects.toThrow(UniqueViolationError);
      await insert(others);
    } finally {
      await harness.close();
    }
  });

  it("a key taken after it expired leaves a gap in the history", async () => {
    let now = 0;
    const harness = new Harness();
    harness.keyForwarding = { now: () => now, retentionMs: DAY };
    try {
      const path = await harness.open();
      const table = await create(path, tableInput("p", [column("id", INT, false)]));
      const insert = (key: number) =>
        autocommit(path, (statement) => statement.table(table).insert(batch(ints([key])), null));
      await insert(1);
      await autocommit(path, (statement) => rekey(statement, INTEGERS, table, [[1, 2]]));
      now = 2 * DAY;
      await insert(1);
      const view = path.pin();
      expect((await path.keyChanges.after(view, 0)).gap).toBe(true);
      view.release();
    } finally {
      await harness.close();
    }
  });

  it("a gap in the history stays when older changes expire after it", async () => {
    let now = 0;
    const harness = new Harness();
    harness.keyForwarding = { now: () => now, retentionMs: DAY };
    try {
      const path = await harness.open();
      const table = await create(path, tableInput("p", [column("id", INT, false)]));
      const insert = (keys: readonly number[]) =>
        autocommit(path, (statement) => statement.table(table).insert(batch(ints(keys)), null));
      const move = (keys: readonly number[]) =>
        autocommit(path, (statement) =>
          rekey(
            statement,
            INTEGERS,
            table,
            keys.map((key) => [key, key + 1000]),
          ),
        );
      const keys = Array.from({ length: 300 }, (_, k) => k + 1);
      await insert(keys);
      await move(keys);
      /** Whether one who heard the first 200 changes is told that others are missing. */
      const isGap = async (): Promise<boolean> => {
        const view = path.pin();
        try {
          const page = await path.keyChanges.after(view, 200);
          if (page.gap) {
            // The history goes on after the last one that is missing.
            expect(page.through).toBeGreaterThanOrEqual(250);
            expect(page.more).toBe(true);
            const next = await path.keyChanges.after(view, page.through);
            expect(next.gap).toBe(false);
            expect(next.runs[0]?.ordinals?.[0]).toBe(page.through + 1);
          }
          return page.gap;
        } finally {
          view.release();
        }
      };
      expect(await isGap()).toBe(false);
      now = 2 * DAY;
      // Change 250 goes with its key; those before it are deleted later, some by each statement.
      await insert([250]);
      expect(await isGap()).toBe(true);
      for (const key of [2001, 2002, 2003]) {
        await insert([key]);
        await move([key]);
        expect(await isGap(), `after the change of ${String(key)}`).toBe(true);
      }
    } finally {
      await harness.close();
    }
  });

  it("names a key by its table, its form and its bytes", () => {
    const short = keyRef(7, new Uint8Array(200));
    const long = keyRef(7, new Uint8Array(201));
    expect([...short.subarray(0, 5)]).toEqual([0, 0, 0, 7, 0]);
    expect([...long.subarray(0, 5)]).toEqual([0, 0, 0, 7, 1]);
    expect([short.length, long.length]).toEqual([205, 37]);
  });

  it("refuses a forward of a kind it does not know, and checkIntegrity reports it", async () => {
    const harness = new Harness();
    harness.keyForwarding = { now: () => 0, retentionMs: DAY };
    try {
      const path = await harness.open();
      const table = await create(path, tableInput("p", [column("id", INT, false)]));
      await autocommit(path, (statement) => statement.table(table).insert(batch(ints([1])), null));
      await autocommit(path, (statement) => rekey(statement, INTEGERS, table, [[1, 2]]));
      const before = path.pin();
      const [forward] = await forwardsAt(before).byOrdinal([1]);
      before.release();
      if (forward === undefined) throw new Error("No forward was stored");
      const fromRef = forward.fromRef.slice();
      fromRef[4] = 3;
      await autocommit(path, (statement) => {
        const { forwards } = (statement as StatementImpl).table(KEY_FORWARDS_TABLE_ID);
        return forwards.update([{ old: forward, next: { ...forward, fromRef } }]);
      });
      const report = await path.checkIntegrity();
      expect(report.ok).toBe(false);
      expect(report.issues).toEqual(["A key forward of an unknown kind"]);
      const view = path.pin();
      await expect(path.keyChanges.after(view, 0)).rejects.toThrow(StoreCorruptionError);
      view.release();
    } finally {
      await harness.close();
    }
  });
});
