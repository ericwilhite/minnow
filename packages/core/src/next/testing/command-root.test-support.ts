/** Concrete low-level root-graph fixture. Its funding is production's NativeRootCredits, prepaid
 * before a test admits competing pressure; owner dispatch itself remains separate and guarded. */
import { expect } from "vitest";
import type { WriteTransaction } from "../access/write-path.js";
import { Governor } from "../memory/governor.js";
import { StatementImpl } from "../write/transaction.js";
import { bindTableRules, tableRuleMinimumBytes } from "../exec/row-rules.js";
import { compileTableRules } from "../exec/rules.js";
import { TriggerBodyRunner } from "../exec/trigger-body.js";
import { clockParameter } from "../exec/parameters.js";
import { ChunkReader } from "../page/reader.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import {
  NativeCommandRoot,
  nativeCommandRootSetupBytes,
  type NativeRootPreparation,
  type NativeCommandRootScope,
} from "../owner/command-root.js";
import { nativePrefixSourceBytes } from "../owner/prefix-images.js";
import { NativeCommandReach, nativeCommandReachBytes } from "../owner/command-reach.js";
import { NATIVE_ROOT_CREDIT_BYTES, openRootCredits } from "../owner/native-root-credits.js";
import { StorageCore } from "./storage-core.js";
let identity = 100000;
function compareNames(left: string, right: string) {
  let i = 0,
    j = 0;
  while (i < left.length && j < right.length) {
    const a = left.codePointAt(i) ?? 0,
      b = right.codePointAt(j) ?? 0;
    if (a !== b) return a - b;
    i += a > 65535 ? 2 : 1;
    j += b > 65535 ? 2 : 1;
  }
  return left.length - i - (right.length - j);
}
export async function commandRootFixture(
  setup: readonly string[],
  sql: string,
  published = false,
  cap = 64 << 20,
  reachableOnly = false,
  beforeStatement?: (tx: WriteTransaction) => Promise<void>,
) {
  const core = new StorageCore(256);
  Object.defineProperty(core.harness, "governor", { value: new Governor(cap) });
  await core.open();
  for (const text of setup) await core.execute(text);
  if (published) {
    await core.harness.path.recycleLog();
    await core.harness.path.quiesce();
  }
  const tx = await core.harness.path.begin();
  await beforeStatement?.(tx);
  const catalog = tx.catalog,
    stop = new AbortController(),
    signal = stop.signal,
    lowered = core.lowerer.lower(sql, { ...core.context(), catalog });
  if (lowered.kind !== "modify") throw new Error("root modify");
  if (lowered.plan.root.op !== "modify") throw new Error("root descriptor");
  const reachGrant = reachableOnly
      ? await core.harness.governor.admit({
          label: "root static reach",
          minimumBytes: nativeCommandReachBytes(catalog),
          spillable: false,
          signal,
        })
      : null,
    nativeReach = reachGrant
      ? await NativeCommandReach.prepare(catalog, lowered.plan.root, reachGrant, { signal })
      : null;
  const definitions = catalog.tables
      .filter((table) => !nativeReach || nativeReach.tables.includes(table.id))
      .map((table) => {
        const expr = core.lowerer.lowerTableRules(table, catalog);
        return { table, expr, program: compileTableRules(table, catalog.version, expr) };
      }),
    triggers = (nativeReach?.triggers ?? catalog.triggers).map((definition) => {
      const owner = catalog.table(definition.tableId);
      if (!owner) throw new Error("trigger owner");
      return {
        definition,
        bodies: definition.statements.map((body) => {
          const lowered = core.lowerer.lower(body.sql, {
            ...core.context(),
            catalog,
            parameterTypes: body.bindings.map((b) => b.type),
          });
          if (lowered.kind !== "modify") throw new Error("body modify");
          return new TriggerBodyRunner(owner, body, lowered.plan);
        }),
      };
    });
  triggers.sort(
    (a, b) =>
      compareNames(a.definition.name, b.definition.name) || a.definition.id - b.definition.id,
  );
  const preparation: NativeRootPreparation = {
      rootId: ++identity,
      catalog,
      frames: nativeReach?.frames ?? 3,
      rowEvents: nativeReach?.rowEvents ?? 16,
      root: lowered.plan,
      triggers,
      tableIds: definitions.map((d) => d.table.id),
      checkTableIds: nativeReach?.checkTables ?? definitions.map((d) => d.table.id),
      defaults: definitions.flatMap(({ table, expr }) =>
        table.columns
          .filter((c) => c.generatedSql === null)
          .map((c) => ({
            tableId: table.id,
            columnId: c.id,
            expr: expr.defaults?.find((d) => d.columnId === c.id)?.expr ?? null,
          })),
      ),
      clock: clockParameter({ kind: "timestamp", zoned: true }, 0n),
    },
    setupBytes = nativeCommandRootSetupBytes(preparation),
    governor = core.harness.governor;
  let bindingBytes = 0,
    sourceBytes = 0;
  for (const def of definitions) {
    bindingBytes += tableRuleMinimumBytes(def.program, 1);
    sourceBytes = Math.max(sourceBytes, nativePrefixSourceBytes(def.table));
  }
  let tables: NativeCommandRootScope["tables"] = [];
  const statement = tx.statement({
    signal,
    rules: (id) => {
      const binding = tables.find((d) => d.table.id === id);
      if (!binding) throw new Error("root rules");
      return binding.rules;
    },
  });
  if (!(statement instanceof StatementImpl)) throw new Error("native statement");
  // The root's accounts are production's, opened as owner dispatch opens them
  // (native-root-credits.ts `openRootCredits`): every growth is a native step
  // (`prepareNativeStep`, which first returns the writer's idle forecasts), then holder growth and
  // a transfer, with private progress. The fixture prepays its setup, rule bindings, 2 MiB of
  // working metadata and a source step before tests admit competing pressure. A test may restart
  // the root in a fresh statement of the same transaction (`useStatement`).
  let current: StatementImpl = statement;
  const credits = await openRootCredits({
    governor,
    signal,
    get statement() {
      return current;
    },
  });
  await credits.reserve(
    { metadata: NATIVE_ROOT_CREDIT_BYTES + setupBytes + (2 << 20), rules: bindingBytes },
    signal,
  );
  await credits.prepareSource(sourceBytes, signal);
  const metadata = credits.metadata,
    source = credits.source;
  tables = definitions.map((d) => ({
    table: d.table,
    rules: bindTableRules(d.program, credits.rules, { capacity: 1, signal }),
  }));
  const before = metadata.allocated,
    spill = new MemorySpillService(),
    scope: NativeCommandRootScope = {
      ...preparation,
      statement,
      tables,
      governor,
      signal,
      funding: {
        metadata,
        source,
        prepareMetadata: (n, s) => credits.prepareMetadata(n, s),
        prepareSource: (n, s) => credits.prepareSource(n, s),
        prepareRules: (_t, _i, _phase, s) => credits.protectRules(bindingBytes + (256 << 10), s),
        // A cancelled root's accounts take no further funding calls (native-root-credits.ts);
        // its credit returns when they close at retirement, as owner dispatch does.
        releaseIdleStep: () => {
          if (!signal.aborted) credits.releaseIdleStep();
        },
        prepareEnd: (s) => credits.prepareEnd(s),
        sourceRoom: () => credits.sourceRoom,
      },
      execution: {
        reads: { open: (pages, chunk, options) => ChunkReader.open(pages, chunk, options) },
        spill,
        queryId: identity,
        statementTime: 0n,
        sequences: null,
        sequenceSession: null,
        returning: "atExecuted",
      },
      checkpoint: () => signal.throwIfAborted(),
    };
  const root = await NativeCommandRoot.create(scope);
  expect(metadata.allocated - before).toBeLessThanOrEqual(setupBytes);
  let retiringStatement: Promise<void> | null = null;
  const retireStatement = () =>
    (retiringStatement ??= (async () => {
      await root.close();
      statement.rollback();
      for (const binding of tables) binding.rules.close();
      nativeReach?.close();
      if (reachGrant) {
        expect(reachGrant.allocated).toBe(0);
        reachGrant.close();
      }
      // The root's own control stays allocated until its accounts close (native-root-credits.ts).
      expect(metadata.allocated).toBe(NATIVE_ROOT_CREDIT_BYTES);
      expect(source.allocated).toBe(0);
      expect(source.loaned).toBe(0);
      await credits.close();
      expect(spill.bytesInUse).toBe(0);
    })());
  const retire = async () => {
    await retireStatement();
    tx.rollback();
  };
  return {
    core,
    tx,
    statement,
    root,
    scope,
    metadata,
    source,
    stop,
    spill,
    setupBytes,
    nativeReach,
    retire,
    retireStatement,
    /** Funds later root steps through `next`, a fresh statement of the same transaction. */
    useStatement(next: StatementImpl) {
      current = next;
    },
    async commit() {
      await root.end();
      const receipt = await tx.commit(null);
      await receipt.durable;
    },
    async close() {
      await retire();
      await core.close();
      expect(governor.usedBytes).toBe(0);
    },
  };
}
