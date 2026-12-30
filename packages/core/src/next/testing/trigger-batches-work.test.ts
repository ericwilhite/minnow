/**
 * What firing row triggers may cost, in counts and not in time, and how a batch of them ends:
 * cancelled, out of memory, or never started (owner/trigger-batches.ts).
 *
 * Law: next/README.md, "Row triggers in batches". Plans, statements and admissions are the
 * statement's, never its rows'; whatever stops a batch leaves nothing behind. Rows and errors are
 * trigger-batches-pglite.test.ts's.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { BodyRowsProgram } from "../owner/body-rows.js";
import { NativeCommandRoot } from "../owner/command-root.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { rowHooksTuning } from "../owner/row-trigger-hooks.js";
import {
  LEAST_BATCH_ROWS,
  ROW_BY_ROW_ROWS,
  TriggerBatches,
  triggerBatchTuning,
  triggerBatchWork,
} from "../owner/trigger-batches.js";
import { StatementImpl } from "../write/transaction.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });

const MiB = 1 << 20;
let owner: Awaited<ReturnType<typeof publicOwner>>;
let db: MinnowDatabaseClient;
beforeEach(async () => {
  owner = await publicOwner({ capBytes: 64 * MiB });
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  for (const sql of [
    "CREATE TABLE src (id INT PRIMARY KEY, k INT, v INT)",
    "CREATE TABLE audit (id INT, old_v INT, new_v INT, at TIMESTAMPTZ)",
    "CREATE TABLE stats (id INT PRIMARY KEY, n INT NOT NULL, total BIGINT)",
    "INSERT INTO stats SELECT g, 0, 0 FROM generate_series(0, 99) s(g)",
  ])
    await db.execute(sql);
});
afterEach(async () => {
  vi.restoreAllMocks();
  triggerBatchTuning.enabled = true;
  rowHooksTuning.enabled = true;
  await db.close();
  await owner.close();
  expect(owner.core.harness.governor.usedBytes).toBe(0);
});

const rows = async (sql: string): Promise<unknown[][]> => (await db.query(sql)).tuples();
const trigger = (event: string, body: string, timing = "AFTER", table = "src"): Promise<unknown> =>
  db.execute(`CREATE TRIGGER t_${event} ${timing} ${event} ON ${table} BEGIN ${body}; END`);
const fill = (from: number, to: number): string =>
  `INSERT INTO src SELECT g, g % 100, g FROM generate_series(${String(from)}, ${String(to)}) s(g)`;

/** Runs `sql` and returns what it took. */
async function cost(sql: string): Promise<{ admissions: number; plans: number; rows: number }> {
  const { governor } = owner.core.harness;
  const spies = [
    vi.spyOn(governor, "admit"),
    vi.spyOn(governor, "admitGroup"),
    vi.spyOn(governor, "tryAdmit"),
  ];
  const lower = vi.spyOn(owner.core.lowerer, "lower");
  const result = await db.execute(sql);
  const admissions = spies.reduce((sum, spy) => sum + spy.mock.calls.length, 0);
  const plans = lower.mock.calls.length;
  vi.restoreAllMocks();
  return { admissions, plans, rows: result.affectedRows ?? -1 };
}

const audit = (id: string, old: string, next: string): string =>
  `INSERT INTO audit VALUES (${id}, ${old}, ${next}, CURRENT_TIMESTAMP)`;
const CASES = [
  ["an audit row per INSERT", "INSERT", audit("NEW.id", "NULL", "NEW.v")],
  ["an audit row per UPDATE", "UPDATE", audit("NEW.id", "OLD.v", "NEW.v")],
  ["an audit row per DELETE", "DELETE", audit("OLD.id", "OLD.v", "NULL")],
  [
    "a counter per INSERT",
    "INSERT",
    "UPDATE stats SET n = n + 1, total = total + NEW.v WHERE id = NEW.k",
  ],
  ["one counter for every INSERT", "INSERT", "UPDATE stats SET n = n + 1 WHERE id = 7"],
  [
    "a condition few rows meet",
    "INSERT",
    "UPDATE stats SET n = n + 1 WHERE id = NEW.k AND NEW.v % 100 = 0",
  ],
  [
    "several statements per row",
    "UPDATE",
    `${audit("NEW.id", "OLD.v", "NEW.v")}; UPDATE stats SET n = n + 1 WHERE id = NEW.k; UPDATE stats SET total = NEW.v WHERE id = OLD.k`,
  ],
] as const;
for (const timing of ["BEFORE", "AFTER"])
  for (const [name, event, body] of CASES)
    it(`${timing} triggers: ${name} costs plans and admissions by statement, not by row`, async () => {
      await trigger(event, body, timing);
      if (event !== "INSERT") await db.execute(fill(1, 6000));
      const statement = (from: number, to: number): string =>
        event === "INSERT"
          ? fill(from, to)
          : event === "UPDATE"
            ? `UPDATE src SET v = v + 1 WHERE id BETWEEN ${String(from)} AND ${String(to)}`
            : `DELETE FROM src WHERE id BETWEEN ${String(from)} AND ${String(to)}`;
      const few = await cost(statement(1, 50));
      const many = await cost(statement(51, 6000));
      expect([few.rows, many.rows]).toEqual([50, 5950]);
      expect(few.admissions).toBeLessThanOrEqual(40);
      expect(many.admissions).toBeLessThanOrEqual(40);
      // The statement and its bodies, once.
      expect(few.plans).toBeLessThanOrEqual(4);
      expect(many.plans).toBeLessThanOrEqual(1);
    });

it("runs the bodies of 6,000 rows in three batches, one write a body and batch", async () => {
  await trigger("INSERT", `${CASES[0][2]}; ${CASES[3][2]}`);
  Object.assign(triggerBatchWork, { statements: 0, batches: 0, events: 0, writes: 0 });
  await db.execute(fill(1, 6000));
  expect(triggerBatchWork).toMatchObject({ statements: 1, events: 6000 });
  expect(triggerBatchWork.batches).toBeLessThanOrEqual(4);
  expect(triggerBatchWork.writes).toBe(2 * triggerBatchWork.batches);
  expect(await rows("SELECT count(*)::int, count(DISTINCT at)::int FROM audit")).toEqual([
    [6000, 1],
  ]);
  expect(await rows("SELECT sum(n)::int, sum(total)::int FROM stats")).toEqual([[6000, 18003000]]);
});

it("a cancelled statement stops between batches and leaves nothing", async () => {
  await trigger("INSERT", `${CASES[0][2]}; ${CASES[3][2]}`);
  await db.execute(fill(1, 10));
  const before = [
    await rows("SELECT * FROM stats ORDER BY id"),
    await rows("SELECT id FROM audit"),
  ];
  for (const at of [1, 2]) {
    const stop = new AbortController();
    const reason = new Error(`stopped in batch ${String(at)}`);
    let runs = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const run = TriggerBatches.prototype.run;
    vi.spyOn(TriggerBatches.prototype, "run").mockImplementation(async function (
      this: TriggerBatches,
    ) {
      if (++runs === at) {
        stop.abort(reason);
        // The owner hears of it on a later turn.
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
      await run.call(this);
    });
    await expect(db.execute(fill(11, 9000), [], { signal: stop.signal })).rejects.toBe(reason);
    vi.restoreAllMocks();
    expect(runs).toBeLessThanOrEqual(at + 1);
    expect([
      await rows("SELECT * FROM stats ORDER BY id"),
      await rows("SELECT id FROM audit"),
    ]).toEqual(before);
    expect(await rows("SELECT count(*)::int FROM src")).toEqual([[10]]);
  }
  await db.execute(fill(11, 3000));
  expect(await rows("SELECT count(*)::int FROM audit")).toEqual([[3000]]);
});

it("a batch given up part way is undone, and its rows then fire one at a time", async () => {
  await trigger("INSERT", `${CASES[0][2]}; ${CASES[3][2]}`);
  triggerBatchTuning.rows = 64;
  try {
    const half = 70;
    // The statement writes its rows in two steps: the first or the second is refused.
    for (const [round, at] of [1, 2].entries()) {
      let captures = 0;
      // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
      const capture = TriggerBatches.prototype.capture;
      vi.spyOn(TriggerBatches.prototype, "capture").mockImplementation(function (
        this: TriggerBatches,
        ...args: Parameters<typeof capture>
      ) {
        if (++captures === at) throw new Error("no memory for the rows");
        capture.apply(this, args);
      });
      Object.assign(triggerBatchWork, { batches: 0, fallbacks: 0 });
      const first = 2 * half * round;
      await db.execute(
        `${fill(first + 1, first + half)} UNION ALL ` +
          `SELECT g, g % 100, g FROM generate_series(${String(first + half + 1)}, ${String(first + 2 * half)}) s(g)`,
      );
      vi.restoreAllMocks();
      expect(captures).toBe(at);
      expect(triggerBatchWork.fallbacks).toBe(1);
      expect(triggerBatchWork.batches > 0).toBe(at === 2);
      const total = first + 2 * half;
      expect(await rows("SELECT count(*)::int, count(DISTINCT id)::int FROM audit")).toEqual([
        [total, total],
      ]);
      expect(await rows("SELECT sum(n)::int FROM stats")).toEqual([[total]]);
    }
  } finally {
    triggerBatchTuning.rows = 2048;
  }
});

/** Runs `run` while other work leaves `free` bytes, and the writer has nothing idle to give back. */
async function beside(free: number, run: () => Promise<unknown>): Promise<void> {
  const { governor, path } = owner.core.harness;
  vi.spyOn(path, "hasReclaimableIdleState").mockReturnValue(false);
  const holder = await governor.admit({
    label: "competitor",
    minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes - free,
    spillable: false,
  });
  Object.assign(triggerBatchWork, { statements: 0, fallbacks: 0 });
  try {
    await run();
  } finally {
    holder.close();
  }
}

it("tries a batch with what is free where that is little, and waits for what it keeps", async () => {
  await trigger("INSERT", CASES[0][2]);
  // Less than the 8 MiB it asks for first. Row by row, these rows took 1,000 times as long.
  await beside(7 * MiB, () => db.execute(fill(1, 20)));
  expect(triggerBatchWork).toMatchObject({ statements: 1, fallbacks: 0 });
  // Less than the 2 MiB it keeps: the wait gets it, and nothing goes row by row.
  const waits = vi.spyOn(TriggerBatches, "startLater");
  await beside(1.5 * MiB, () => db.execute(fill(21, 40)));
  expect(waits).toHaveBeenCalledTimes(1);
  expect(triggerBatchWork).toMatchObject({ statements: 1, fallbacks: 0 });
  expect(await rows("SELECT count(*)::int FROM audit")).toEqual([[40]]);
});

it("starts a batch in what the writer kept idle, where nothing else is free", async () => {
  await trigger("INSERT", CASES[0][2]);
  // Committed rows no flush has written yet.
  await db.execute(fill(1, 10_000));
  await beside(1.5 * MiB, () => {
    vi.restoreAllMocks();
    return db.execute(fill(10_001, 10_020));
  });
  expect(triggerBatchWork).toMatchObject({ statements: 1, fallbacks: 0 });
  expect(await rows("SELECT count(*)::int FROM audit")).toEqual([[10_020]]);
});

it("runs batches where only the writer holds the memory, and leaves it most of what is free", async () => {
  await trigger("INSERT", CASES[0][2]);
  const { governor } = owner.core.harness;
  const tryAdmit = governor.tryAdmit.bind(governor);
  const asked: number[] = [];
  let short = false;
  vi.spyOn(governor, "tryAdmit").mockImplementation((options) => {
    if (!options.label.startsWith("triggers#")) return tryAdmit(options);
    asked.push(options.minimumBytes);
    // The writer's own rows and forecasts leave too little for the first ask.
    return short && options.minimumBytes > 4 * MiB ? null : tryAdmit(options);
  });
  Object.assign(triggerBatchWork, { statements: 0, fallbacks: 0 });
  await db.execute(fill(1, 20));
  short = true;
  await db.execute(fill(21, 40));
  expect(triggerBatchWork).toMatchObject({ statements: 2, fallbacks: 0 });
  // What must be free, then what it keeps of it.
  expect(asked).toEqual([8 * MiB, 2 * MiB, 8 * MiB, 2 * MiB]);
  expect(await rows("SELECT count(*)::int FROM audit")).toEqual([[40]]);
});

// eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
const { attach, capture } = TriggerBatches.prototype;
/** Refuses each attempt with `refusal` once it captured more than `rowsBefore` rows. */
function refuseAfter(rowsBefore: number, refusal: MemoryAdmissionError): void {
  const captured = new WeakMap<TriggerBatches, number>();
  vi.spyOn(TriggerBatches.prototype, "capture").mockImplementation(function (
    this: TriggerBatches,
    ...args: Parameters<typeof capture>
  ) {
    captured.set(this, (captured.get(this) ?? 0) + args[5]);
    if ((captured.get(this) ?? 0) > rowsBefore) throw refusal;
    capture.apply(this, args);
  });
}

/** The statements that go row by row, in their own writer or (`native`) in native-command.ts. */
function rowByRowRuns(native: boolean) {
  rowHooksTuning.enabled = !native;
  return native ? vi.spyOn(NativeCommandRoot, "create") : vi.spyOn(BodyRowsProgram, "compile");
}

it.each([
  ["its own writer", false],
  ["native commands", true],
])(
  "in %s, runs a statement refused memory row by row only while it has changed few rows",
  async (_, native) => {
    await trigger("INSERT", CASES[0][2]);
    const rowByRow = rowByRowRuns(native);
    const refusal = new MemoryAdmissionError("a batch", 1, 0);
    Object.assign(triggerBatchWork, { fallbacks: 0 });
    refuseAfter(100, refusal);
    await db.execute(fill(1, 200));
    expect(triggerBatchWork.fallbacks).toBe(1);
    expect(rowByRow).toHaveBeenCalledTimes(1);
    expect(await rows("SELECT count(*)::int FROM audit")).toEqual([[200]]);
    // Past `ROW_BY_ROW_ROWS`, the bodies' own rows too, the refusal stands: nothing runs again.
    refuseAfter(3_000, refusal);
    await expect(db.execute(fill(3_001, 9_000))).rejects.toMatchObject({
      sqlState: "53200",
      overCap: false,
    });
    expect(triggerBatchWork.fallbacks).toBe(1);
    expect(rowByRow).toHaveBeenCalledTimes(1);
    expect(await rows("SELECT count(*)::int FROM audit")).toEqual([[200]]);
  },
);

it("ends row by row with the refusal that led to it once it has changed many rows", async () => {
  await trigger("INSERT", CASES[0][2]);
  vi.spyOn(TriggerBatches, "start").mockReturnValue(null);
  vi.spyOn(TriggerBatches, "startLater").mockRejectedValue(
    new MemoryAdmissionError("a batch", 1, 0, "waits for a query"),
  );
  const noteChanged = vi.spyOn(StatementImpl.prototype, "noteChanged");
  const changes = () => noteChanged.mock.calls.reduce((sum, [count]) => sum + count, 0);
  Object.assign(triggerBatchWork, { fallbacks: 0 });
  // Each row changes two: its own and the one its trigger adds.
  await db.execute(fill(1, ROW_BY_ROW_ROWS / 2));
  expect(changes()).toBe(ROW_BY_ROW_ROWS);
  noteChanged.mockClear();
  await expect(db.execute(fill(3_001, 9_000))).rejects.toMatchObject({
    sqlState: "53200",
    message: expect.stringContaining("waits for a query") as string,
  });
  expect(changes()).toBe(ROW_BY_ROW_ROWS + 1);
  // It is not run a second time.
  expect(triggerBatchWork.fallbacks).toBe(2);
  vi.restoreAllMocks();
  expect(await rows("SELECT count(*)::int, (SELECT count(*)::int FROM src) FROM audit")).toEqual([
    [ROW_BY_ROW_ROWS / 2, ROW_BY_ROW_ROWS / 2],
  ]);
  expect(await db.checkIntegrity()).toMatchObject({ ok: true });
});

it("does not limit a statement whose triggers must run row by row", async () => {
  // The body's target has its own trigger.
  await trigger("INSERT", CASES[3][2]);
  await trigger(
    "UPDATE",
    "INSERT INTO audit VALUES (NEW.id, OLD.n, NEW.n, NULL)",
    "AFTER",
    "stats",
  );
  Object.assign(triggerBatchWork, { statements: 0 });
  const count = ROW_BY_ROW_ROWS / 2;
  await db.execute(fill(1, count));
  expect(triggerBatchWork.statements).toBe(0);
  expect(await rows("SELECT count(*)::int, (SELECT sum(n)::int FROM stats) FROM audit")).toEqual([
    [count, count],
  ]);
});

it.each([
  ["its own writer", false],
  ["native commands", true],
])(
  "before %s, makes its batches smaller when their own memory is refused, down to a least size",
  async (_, native) => {
    await db.execute("CREATE TABLE source (id INT PRIMARY KEY, pad TEXT)");
    await db.execute("CREATE TABLE wide (id INT, pad TEXT)");
    await trigger("UPDATE", "INSERT INTO wide VALUES (NEW.id, NEW.pad)", "AFTER", "source");
    await db.execute(
      "INSERT INTO source SELECT g, repeat('w', 960) FROM generate_series(1, 3000) s(g)",
    );
    const { governor } = owner.core.harness;
    const tryAdmit = governor.tryAdmit.bind(governor);
    let room = 0;
    vi.spyOn(governor, "tryAdmit").mockImplementation((options) => {
      if (!options.label.startsWith("triggers#") || options.minimumBytes > 4 * MiB)
        return tryAdmit(options);
      const grant = tryAdmit({ ...options, minimumBytes: room });
      if (grant !== null) grant.tryGrow = () => false;
      return grant;
    });
    const steps: number[] = [];
    vi.spyOn(TriggerBatches.prototype, "attach").mockImplementation(function (
      this: TriggerBatches,
      statement,
    ) {
      steps.push(statement.stepRows);
      attach.call(this, statement);
    });
    const rowByRow = rowByRowRuns(native);
    Object.assign(triggerBatchWork, { fallbacks: 0 });
    // Room for the rows of 512, not of 2,048.
    room = 1_200_000;
    await db.execute("UPDATE source SET pad = pad || 'x'");
    expect(new Set(steps)).toEqual(new Set([2_048, 512]));
    expect(
      await rows("SELECT count(*)::int, min(length(pad)), max(length(pad)) FROM wide"),
    ).toEqual([[3_000, 961, 961]]);
    expect([triggerBatchWork.fallbacks, rowByRow.mock.calls.length]).toEqual([0, 0]);
    // No room for the least batch: row by row it is refused, and the refusal says what to do.
    steps.length = 0;
    room = 64 * 1024;
    await expect(db.execute("UPDATE source SET pad = pad || 'y'")).rejects.toMatchObject({
      sqlState: "53200",
      overCap: false,
      message: expect.stringMatching(
        /cursors, live queries or other queries.*fewer rows/,
      ) as string,
    });
    expect(new Set(steps)).toEqual(new Set([2_048, 512, LEAST_BATCH_ROWS]));
    // Its own writer meets the limit before it runs the first AFTER trigger's body.
    expect([triggerBatchWork.fallbacks, rowByRow.mock.calls.length]).toEqual([1, native ? 1 : 0]);
  },
);

/** What `fill(1, 130)` does to `k`: 0 to 99, then 1 to 30 again. */
const KEYS = Array.from({ length: 100 }, (_, k) => k);
const times = (k: number): number => (k >= 1 && k <= 30 ? 2 : 1);

/** Shapes whose rows could tell a batch from row by row: none is started. */
const REFUSED: ReadonlyArray<readonly [string, readonly string[], string, unknown[][]]> = [
  [
    "a body's target has its own trigger",
    [
      "CREATE TRIGGER a AFTER INSERT ON src BEGIN UPDATE stats SET n = n + 1 WHERE id = NEW.k; END",
      "CREATE TRIGGER b AFTER UPDATE ON stats BEGIN INSERT INTO audit VALUES (NEW.id, OLD.n, NEW.n, NULL); END",
    ],
    "SELECT id, old_v, new_v FROM audit ORDER BY id, new_v",
    KEYS.flatMap((k) =>
      times(k) === 2
        ? [
            [k, 0, 1],
            [k, 1, 2],
          ]
        : [[k, 0, 1]],
    ),
  ],
  [
    // Each row adds one before it is written; after them all, each doubles.
    "BEFORE and AFTER bodies write one table",
    [
      "CREATE TRIGGER a BEFORE INSERT ON src BEGIN UPDATE stats SET n = n + 1 WHERE id = NEW.k; END",
      "CREATE TRIGGER b AFTER INSERT ON src BEGIN UPDATE stats SET n = n * 2 WHERE id = NEW.k; END",
    ],
    "SELECT id, n FROM stats ORDER BY id",
    KEYS.map((k) => [k, times(k) === 2 ? 8 : 2]),
  ],
  [
    "no index finds the body's rows",
    [
      "UPDATE stats SET total = id",
      "CREATE TRIGGER a AFTER INSERT ON src BEGIN UPDATE stats SET n = n + 1 WHERE total = NEW.k; END",
    ],
    "SELECT id, n FROM stats ORDER BY id",
    KEYS.map((k) => [k, times(k)]),
  ],
  [
    // The second row with a key finds no row left under it.
    "a body moves a key",
    [
      "CREATE TRIGGER a AFTER INSERT ON src BEGIN UPDATE stats SET id = id + 1000 WHERE id = NEW.k; END",
    ],
    "SELECT id FROM stats ORDER BY id",
    KEYS.map((k) => [k + 1000]),
  ],
  [
    "a body deletes rows another table references",
    [
      "CREATE TABLE child (id INT PRIMARY KEY, s INT REFERENCES stats (id) ON DELETE CASCADE)",
      "INSERT INTO child VALUES (1, 1), (2, NULL)",
      "CREATE TRIGGER a AFTER INSERT ON src BEGIN DELETE FROM stats WHERE id = NEW.k; END",
    ],
    "SELECT id FROM child ORDER BY id",
    [[2]],
  ],
];
for (const [name, setup, query, expected] of REFUSED)
  it(`runs row by row where ${name}`, async () => {
    for (const sql of setup) await db.execute(sql);
    Object.assign(triggerBatchWork, { statements: 0 });
    await db.execute(fill(1, 130));
    expect(triggerBatchWork.statements).toBe(0);
    expect(await rows(query)).toEqual(expected);
  });
