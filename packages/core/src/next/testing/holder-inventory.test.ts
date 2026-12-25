/**
 * Every engine holder (holder growth, `holdsCredit`) reports what it keeps while it waits, by one
 * of the kinds in memory/holder-reports.test-support.ts, so none holds credit nobody named
 * (memory/README.md "Holder inventory", #71 r5). Each site is a row of `HOLDER_INVENTORY`; the
 * source scan fails on a site without a row, and each row is checked through the real engine
 * wiring: the request the site makes reports its kind and what the engine really keeps, and, made
 * to wait under pressure, a turn-less reader queued beside it still has room (a nameless holder
 * leaves it none: #71 r4 E1).
 */
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join, relative } from "node:path";
import { fileURLToPath } from "node:url";
import { expect, it, onTestFinished, vi } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { SERVABLE_QUEUE_REACH } from "../../testing/reach.js";
import {
  Governor,
  HolderChainInvariantError,
  type AdmitOptions,
  type Grant,
  type NativeGrantGroupOptions,
  type WaitingHoldings,
} from "../memory/governor.js";
import {
  HOLDER_REPORTS,
  holderReportOf,
  type HolderReport,
} from "../memory/holder-reports.test-support.js";
import { migrateCatalog } from "../owner/catalog-migration.js";
import { openOwner } from "../owner/native-boot.js";
import { ProtocolClient } from "../owner/client.js";
import { NativeRootCredits } from "../owner/native-root-credits.js";
import { SCRATCH_CONTROL_BYTES } from "../spill/scratch-ranges.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import { WriteCredits } from "../write/credits.js";
import type { WritePathImpl } from "../write/engine.js";
import {
  Harness,
  INT,
  NO_RULES,
  autocommit,
  batch,
  column as writeColumn,
  ints,
  tableInput,
} from "../write/test-support.js";
import { StatementImpl } from "../write/transaction.js";
import { snapshotOwner } from "./snapshot-owner-support.js";
import { StorageCore } from "./storage-core.js";

interface Row {
  /** The source file of the site, under next/. */
  readonly file: string;
  /** The request's label (a prefix for "complete grow …"). */
  readonly label: string;
  /** The kinds its requests report. */
  readonly reports: readonly HolderReport[];
}

/** memory/README.md "Holder inventory": one row per holder site. */
export const HOLDER_INVENTORY: readonly Row[] = [
  {
    file: "write/range-cursor.ts",
    label: "write index range",
    reports: ["held grants and a lent owner"],
  },
  {
    file: "owner/catalog-migration.ts",
    label: "migration/identity",
    reports: ["held grants and a lent owner"],
  },
  {
    file: "owner/added-default.ts",
    label: "alter/added-default",
    reports: ["held grants and a lent owner"],
  },
  {
    file: "owner/native-root-credits.ts",
    label: "native root step",
    reports: ["held grants and a lent owner"],
  },
  {
    file: "write/credits.ts",
    label: "complete grow",
    reports: ["owner work", "held grants and a lent owner"],
  },
  {
    file: "write/credits.ts",
    label: "write owner minimum",
    reports: ["permanent only", "held grants and a lent owner"],
  },
  { file: "write/snapshot-load.ts", label: "portable snapshot load", reports: ["kept bytes"] },
  {
    file: "owner/native-boot.ts",
    label: "shared scratch control",
    reports: ["held grants and a lent owner"],
  },
  {
    file: "owner/native-boot.ts",
    label: "owner startup",
    // Inside an import reopen, it keeps the import's funding grants beside permanent scratch control.
    reports: ["permanent only", "held grants and a lent owner"],
  },
  {
    file: "owner/native-boot.ts",
    label: "snapshot publication check",
    // The import's funding (transport, spool credit), and at the publish attempt the load's grant,
    // held while the check waits (#71 r9 P1 2, r11).
    reports: ["held grants and a lent owner"],
  },
  {
    file: "owner/native-boot.ts",
    label: "in-memory snapshot scratch",
    // What the publication check names: an import into an in-memory store spools into the cap.
    reports: ["held grants and a lent owner"],
  },
];

/**
 * Sites that forward their caller's holder growth unchanged (its report included), and
 * `holdsCredit:` sites that are not holder growth: a session's `BeginOptions.holdsCredit` (#77's
 * turnstile flag: it holds a read pin while it waits for the turn).
 */
const FORWARDING: Readonly<Record<string, number>> = {
  "exec/preparation.ts": 2,
  "owner/compose.ts": 1,
};

const ALL = { lower: null, upper: null };

const NEXT = fileURLToPath(new URL("..", import.meta.url));

function engineSources(dir: string): string[] {
  const files: string[] = [];
  for (const name of readdirSync(dir)) {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) {
      if (relative(NEXT, path) !== "testing") files.push(...engineSources(path));
    } else if (
      name.endsWith(".ts") &&
      !name.endsWith(".test.ts") &&
      !name.includes("test-support") &&
      !name.includes(".bench.")
    )
      files.push(path);
  }
  return files;
}

it("names every holder site of the engine in the inventory", () => {
  const sites = new Map<string, number>();
  for (const path of engineSources(NEXT)) {
    const count = readFileSync(path, "utf8").match(/holdsCredit:/gu)?.length ?? 0;
    if (count > 0) sites.set(relative(NEXT, path), count);
  }
  const expected = new Map<string, number>(Object.entries(FORWARDING));
  for (const row of HOLDER_INVENTORY) expected.set(row.file, (expected.get(row.file) ?? 0) + 1);
  expect(Object.fromEntries(sites)).toEqual(Object.fromEntries(expected));
});

it("lists every row in the README's holder inventory, by a known kind", () => {
  const readme = readFileSync(join(NEXT, "memory/README.md"), "utf8");
  const section = readme.slice(readme.indexOf("## Holder inventory"));
  expect(section.length).toBeLessThan(readme.length);
  for (const row of HOLDER_INVENTORY) {
    expect(section, row.label).toContain(`\`${row.label}`);
    expect(section, row.file).toContain(row.file);
    for (const report of row.reports) {
      expect(HOLDER_REPORTS, row.label).toContain(report);
      expect(section, `${row.label}: ${report}`).toContain(report);
    }
  }
});

/**
 * The suite itself proves the inventory complete (#71 r5): every suite runs with
 * `MINNOW_REQUIRE_HOLDER_REPORTS=1`, where holder growth that reports nothing of what it keeps,
 * and does not say `nameless`, is an invariant error before it queues. A site the scan above
 * cannot see (a shorthand `holdsCredit`, a shared spread) still fails wherever it runs.
 */
it("refuses holder growth that reports nothing, in every suite", async () => {
  expect(process.env.MINNOW_REQUIRE_HOLDER_REPORTS).toBe("1");
  const g = new Governor(4 << 20);
  const chain = g.openHolderChain("writer", "writer");
  const holdsCredit = chain;
  await expect(
    g.admit({ label: "shorthand holder", minimumBytes: 1024, spillable: false, holdsCredit }),
  ).rejects.toBeInstanceOf(HolderChainInvariantError);
  await expect(
    g.admitGroup({
      label: "spread holder",
      grants: [{ label: "spread holder", minimumBytes: 1024, spillable: false }],
      ...{ holdsCredit },
    }),
  ).rejects.toBeInstanceOf(HolderChainInvariantError);
  const named = await g.admit({
    label: "external holder",
    minimumBytes: 1024,
    spillable: false,
    holdsCredit,
    nameless: true,
  });
  named.close();
  chain.close();
  expect(g.usedBytes).toBe(0);
});

it("generates a queued holder of every kind", () => {
  for (const report of HOLDER_REPORTS)
    expect(SERVABLE_QUEUE_REACH).toContain(`a queued holder reporting ${report}`);
});

// ---- the real wiring ----

interface Seen {
  readonly label: string;
  readonly governor: Governor;
  readonly report: HolderReport;
  readonly holdings: WaitingHoldings | null;
  readonly permanent: number;
  /** What the governor held when it was made. */
  readonly used: number;
  /** Made to wait under pressure: whether it queued, and a turn-less reader's bound beside it. */
  readonly probe: { readonly queued: boolean; readonly bound: number } | null;
}

/**
 * Records every holder request any governor receives, as the governor reads it, and makes the
 * first of each label wait under pressure (everything free taken, released a turn later): the
 * bound a turn-less reader naming nothing gets beside it then.
 */
function recordHolders(onSeen?: (request: Seen) => void): Seen[] {
  const seen: Seen[] = [];
  const probed = new Set<string>();
  /* eslint-disable @typescript-eslint/unbound-method -- Rebound below. */
  const admit = Governor.prototype.admit,
    admitGroup = Governor.prototype.admitGroup;
  /* eslint-enable @typescript-eslint/unbound-method */
  const holder = <T>(
    governor: Governor,
    options: AdmitOptions | NativeGrantGroupOptions,
    forward: () => Promise<T>,
  ): Promise<T> => {
    if (options.holdsCredit === undefined) return forward();
    const label = options.label.startsWith("complete grow") ? "complete grow" : options.label;
    const report = holderReportOf(options);
    const holdings = options.holdings?.() ?? null;
    const permanent = governor.permanentBytes;
    const used = governor.usedBytes;
    // The writer's own work is probed outside a writing transaction: under pressure inside one,
    // its growth's release of idle credit can deny the running statement's next metadata read
    // (a separate finding, reported with #71 r5), which is not what this row checks.
    const inside = label === "complete grow" && options.holdsCredit.transactionOpen;
    if (probed.has(label) || inside) {
      const request = { label, governor, report, holdings, permanent, used, probe: null };
      seen.push(request);
      onSeen?.(request);
      return forward();
    }
    probed.add(label);
    // The room of its own capacity class: the shared reserve stays for others' progress (a read
    // step denied it would fail, not wait), unless the holder may use it.
    const whole = "includesProgress" in options && options.includesProgress;
    const free = governor.capBytes - (whole ? 0 : governor.reserveBytes) - governor.usedBytes;
    const pressure =
      free > 0
        ? admitGroup.call(governor, {
            label: "inventory pressure",
            ...(whole ? { includesProgress: true } : {}),
            grants: [{ label: "inventory pressure", minimumBytes: free, spillable: false }],
          })
        : Promise.resolve([] as readonly Grant[]);
    const result = forward();
    const queued = !governor.canAdmitNow(0, true);
    const bound = governor.servableNow({ grants: [] });
    const request = {
      label,
      governor,
      report,
      holdings,
      permanent,
      used,
      probe: { queued, bound },
    };
    seen.push(request);
    onSeen?.(request);
    setImmediate(() => {
      void pressure.then((grants) => {
        for (const grant of grants) grant.close();
      });
    });
    return result;
  };
  const admitSpy = vi.spyOn(Governor.prototype, "admit").mockImplementation(function (
    this: Governor,
    options,
  ) {
    return holder(this, options, () => admit.call(this, options));
  });
  const groupSpy = vi.spyOn(Governor.prototype, "admitGroup").mockImplementation(function (
    this: Governor,
    options,
  ) {
    return holder(this, options, () => admitGroup.call(this, options));
  });
  onTestFinished(() => {
    admitSpy.mockRestore();
    groupSpy.mockRestore();
  });
  return seen;
}

/** The checks every row shares: its kind, and room for a reader beside it while it waits. */
function checkRow(seen: readonly Seen[], row: Row): Seen[] {
  const mine = seen.filter((request) => request.label === row.label);
  expect(mine.length, `${row.label} reached`).toBeGreaterThan(0);
  for (const request of mine) expect(row.reports, row.label).toContain(request.report);
  const probe = mine.find((request) => request.probe !== null)?.probe;
  expect(probe?.queued, `${row.label} waited under pressure`).toBe(true);
  // Beside it, a turn-less reader is bounded by what it keeps, not by what is held now.
  expect(probe?.bound ?? 0, `${row.label}: a reader's bound beside it`).toBeGreaterThan(0);
  return mine;
}

const sameGrants = (a: readonly Grant[] | undefined, b: readonly Grant[]) => {
  expect(new Set(a ?? [])).toEqual(new Set(b));
  expect(b.length).toBeGreaterThan(0);
};

const writerOf = (path: WritePathImpl) => path.writerHoldings().grants;

const ROW_TESTS: Readonly<Record<string, () => Promise<void>>> = {
  async "write index range"() {
    const h = new Harness("strict", "memory"),
      p = await h.open();
    try {
      let t = 0;
      await autocommit(p, async (st) => {
        t =
          (
            await st.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [writeColumn("id", INT, false)]),
            })
          ).id ?? 0;
      });
      await autocommit(p, (st) => st.table(t).insert(batch(ints([1, 2])), null));
      await p.quiesce();
      const seen = recordHolders();
      // The cursor waits as holder growth only when its scratch is not granted at once.
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound below.
      const tryAdmit = Governor.prototype.tryAdmit;
      const once = vi.spyOn(Governor.prototype, "tryAdmit").mockImplementation(function (
        this: Governor,
        options,
      ) {
        if (options.label === "write index range") {
          once.mockRestore();
          return null;
        }
        return tryAdmit.call(this, options);
      });
      onTestFinished(() => {
        once.mockRestore();
      });
      const tx = await p.begin(),
        statement = tx.statement({ rules: () => NO_RULES }),
        reader = statement.view.index(t, p.catalog.table(t)?.primaryKey ?? 0),
        cursor = reader.range(ALL, "asc");
      try {
        expect(await cursor.next(new Float64Array(1))).toBe(1);
      } finally {
        cursor.close();
        tx.rollback();
      }
      const [request] = checkRow(seen, row("write index range"));
      sameGrants(request?.holdings?.lent?.grants, writerOf(p));
    } finally {
      await h.close();
    }
  },

  async "migration/identity"() {
    const core = await new StorageCore(4).open();
    try {
      const migrate = (definition: Parameters<typeof migrateCatalog>[3]) =>
        migrateCatalog(core.harness.path, core.lowerer, core.harness.governor, definition);
      await migrate(schema([table("t", { id: column.integer().unique() })]));
      await core.writeBatch("insertBatch", "t", [{ id: 7 }]);
      const seen = recordHolders();
      await migrate(schema([table("t", { id: column.integer().unique().autoIncrement() })]));
      const [request] = checkRow(seen, row("migration/identity"));
      sameGrants(request?.holdings?.lent?.grants, writerOf(core.harness.path));
      expect(typeof request?.holdings?.pins).toBe("function");
    } finally {
      await core.close();
    }
  },

  async "alter/added-default"() {
    const core = await new StorageCore(4).open();
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY)");
      const seen = recordHolders();
      await core.execute("ALTER TABLE t ADD COLUMN c DATE DEFAULT CURRENT_DATE");
      const [request] = checkRow(seen, row("alter/added-default"));
      sameGrants(request?.holdings?.lent?.grants, writerOf(core.harness.path));
      expect(typeof request?.holdings?.pins).toBe("function");
    } finally {
      await core.close();
    }
  },

  async "native root step"() {
    const core = await new StorageCore(64).open();
    let credits: NativeRootCredits | null = null;
    const stop = new AbortController();
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY,v TEXT)");
      const transaction = await core.harness.path.begin();
      try {
        const statement = transaction.statement({ signal: stop.signal, rules: () => NO_RULES });
        if (!(statement instanceof StatementImpl)) throw new TypeError("Expected native statement");
        // Outside a preparation: the root's own step.
        credits = await NativeRootCredits.open({
          governor: core.harness.governor,
          signal: stop.signal,
          statement,
        });
        const seen = recordHolders();
        await credits.reserve({ metadata: 64 << 10, rules: 8192, parameters: 4096 }, stop.signal);
        const [request] = checkRow(seen, row("native root step"));
        const roles = [credits.metadata, credits.source, credits.rules, credits.parameters];
        for (const grant of roles) expect(request?.holdings?.grants).toContain(grant);
        sameGrants(request?.holdings?.lent?.grants, writerOf(core.harness.path));
      } finally {
        await credits?.close();
        transaction.rollback();
      }
    } finally {
      await core.close();
    }
  },

  async "complete grow"() {
    const core = await new StorageCore(64).open();
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, s TEXT)");
      // A statement's step hands its statement's holdings to the growth, which passes them
      // unchanged into its request (write/credits.ts `#growTo`; queued only when no idle account
      // funds it: testing/servable-holder-keeps.test.ts B2 makes it wait).
      // The writer's holdings are one live object (#71 r10): what the step lends is read at the
      // step, beside the writer's grants then.
      const steps: Array<{
        holdings: WaitingHoldings;
        lent: readonly Grant[] | undefined;
        writer: readonly Grant[];
      }> = [];
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Rebound below.
      const prepare = WriteCredits.prototype.prepareMetadata;
      const spy = vi.spyOn(WriteCredits.prototype, "prepareMetadata").mockImplementation(function (
        this: WriteCredits,
        bytes,
        signal,
        progress,
        holdings,
      ) {
        if (holdings !== undefined) {
          const held = holdings();
          steps.push({
            holdings: held,
            lent: held.lent === undefined ? undefined : [...held.lent.grants],
            writer: [...writerOf(core.harness.path)],
          });
        }
        return prepare.call(this, bytes, signal, progress, holdings);
      });
      onTestFinished(() => {
        spy.mockRestore();
      });
      const seen = recordHolders();
      // Its flushes and merges grow the writer's own accounts (owner work).
      await core.execute(`INSERT INTO t SELECT g, 'a' FROM generate_series(1, 20000) AS g`);
      await core.execute(`UPDATE t SET s = '${"q".repeat(48)}'`);
      await core.harness.path.quiesce();
      const mine = checkRow(seen, row("complete grow"));
      expect(mine.map((request) => request.report)).toContain("owner work");
      // A commit's growth is its session's: with no statement open it keeps only the writer's.
      for (const request of mine)
        if (request.report !== "owner work") {
          expect([...(request.holdings?.grants ?? [])]).toEqual([]);
          sameGrants(request.holdings?.lent?.grants, writerOf(core.harness.path));
        }
      expect(steps.length, "a statement step's growth").toBeGreaterThan(0);
      for (const { holdings, lent, writer } of steps) {
        expect(holderReportOf({ holdings: () => holdings })).toBe("held grants and a lent owner");
        sameGrants(lent, writer);
      }
    } finally {
      await core.close();
    }
  },

  async "write owner minimum"() {
    await nativeImportReopen(async (seen) => {
      const mine = checkRow(seen, row("write owner minimum"));
      // What it keeps is the registered permanent scratch control plus the import's funding.
      for (const request of mine) {
        expect(request.permanent).toBeGreaterThanOrEqual(SCRATCH_CONTROL_BYTES);
        expect(request.holdings?.grants.length ?? 0).toBeGreaterThan(0);
      }
    });
  },

  async "owner startup"() {
    await nativeImportReopen(async (seen) => {
      const mine = checkRow(seen, row("owner startup"));
      for (const request of mine) {
        expect(request.permanent).toBeGreaterThanOrEqual(SCRATCH_CONTROL_BYTES);
        expect(request.holdings?.grants.length ?? 0).toBeGreaterThan(0);
      }
    });
  },

  async "shared scratch control"() {
    const seen = recordHolders();
    const owner = await openOwner({
      backend: new SimBackend(new SimDisk()),
      memoryLimitBytes: 64 << 20,
    });
    try {
      const [request] = checkRow(seen, row("shared scratch control"));
      expect(request?.holdings?.lent?.grants.length ?? 0).toBeGreaterThan(0);
    } finally {
      await owner.close();
    }
  },

  async "portable snapshot load"() {
    const source = await snapshotOwner("OPFS", "inventory-source"),
      target = await snapshotOwner("OPFS", "inventory-target");
    try {
      const from = await source.current.connect(),
        into = await target.current.connect();
      await from.query("CREATE TABLE t (v INT)");
      await from.query("INSERT INTO t VALUES (1), (2)");
      const archive = await from.exportSnapshot();
      const seen = recordHolders();
      await into.importSnapshot(archive);
      const [request] = checkRow(seen, row("portable snapshot load"));
      const kept = request?.holdings?.retainedInput?.() ?? 0;
      expect(kept).toBeGreaterThan(0);
      // Each byte once: its kept bytes beside the permanent holdings (the owner's spill credit is
      // one, not kept bytes too) fit in what was held (#71 r5).
      expect(kept + (request?.permanent ?? 0)).toBeLessThanOrEqual(request?.used ?? 0);
      // The reopen inside the import keeps the import's transport grant (#71 r5).
      const startup = seen.filter((entry) => entry.label === "owner startup");
      expect(startup.some((entry) => (entry.holdings?.grants.length ?? 0) > 0)).toBe(true);
    } finally {
      await source.close();
      await target.close();
    }
  },

  async "snapshot publication check"() {
    const source = await snapshotOwner("OPFS", "inventory-check-source"),
      target = await snapshotOwner("OPFS", "inventory-check-target");
    try {
      const from = await source.current.connect(),
        into = await target.current.connect();
      await from.query("CREATE TABLE t (v INT)");
      await from.query("INSERT INTO t VALUES (1)");
      const archive = await from.exportSnapshot();
      const seen = recordHolders();
      await into.importSnapshot(archive);
      // It names the import's funding (its transport grant at least), held while it waits.
      const mine = checkRow(seen, row("snapshot publication check"));
      expect(mine.some((entry) => (entry.holdings?.grants.length ?? 0) > 0)).toBe(true);
    } finally {
      await source.close();
      await target.close();
    }
  },

  async "in-memory snapshot scratch"() {
    const source = await snapshotOwner("OPFS", "inventory-scratch-source");
    const target = await openOwner({
      backend: new MemoryBackend(),
      memoryLimitBytes: 64 << 20,
    });
    const pair = new MessageChannel(),
      into = new ProtocolClient();
    try {
      const from = await source.current.connect();
      await from.query("CREATE TABLE t (v INT)");
      await from.query("INSERT INTO t VALUES (1)");
      const archive = await from.exportSnapshot();
      target.accept(pair.port1);
      await into.connect(pair.port2);
      const seen = recordHolders();
      await into.importSnapshot(archive);
      const mine = checkRow(seen, row("in-memory snapshot scratch"));
      expect(mine.every((entry) => (entry.holdings?.grants.length ?? 0) > 0)).toBe(true);
    } finally {
      into.close();
      pair.port1.close();
      pair.port2.close();
      await target.close();
      await source.close();
    }
  },
};

/** A shipped native owner running an import reopen over persistent scratch, recorded. */
async function nativeImportReopen(check: (seen: readonly Seen[]) => Promise<void>): Promise<void> {
  const source = await snapshotOwner("OPFS", "inventory-reopen-source"),
    target = await snapshotOwner("OPFS", "inventory-reopen-target");
  try {
    const from = await source.current.connect(),
      into = await target.current.connect();
    await from.query("CREATE TABLE t (v INT)");
    await from.query("INSERT INTO t VALUES (1)");
    const archive = await from.exportSnapshot();
    const seen = recordHolders();
    await into.importSnapshot(archive);
    await check(seen);
  } finally {
    await source.close();
    await target.close();
  }
}

function row(label: string): Row {
  const found = HOLDER_INVENTORY.find((entry) => entry.label === label);
  if (found === undefined) throw new Error(`No inventory row ${label}`);
  return found;
}

it("checks every inventory row through the engine", () => {
  expect(Object.keys(ROW_TESTS).sort()).toEqual(
    HOLDER_INVENTORY.map((entry) => entry.label).sort(),
  );
});

for (const entry of HOLDER_INVENTORY)
  it(`${entry.label} (${entry.file}) reports what it keeps`, async () => {
    const test = ROW_TESTS[entry.label];
    if (test === undefined) throw new Error(`No test for ${entry.label}`);
    await test();
  });
