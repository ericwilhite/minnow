/**
 * A write transaction's statement reports one pin set while its views are the same (#77 r2
 * review P3: `waitingHoldings().pins` joined a new set on every call, so the knot ledger, which
 * reuses a member's part while its set is the same object, re-read every transaction member on
 * every drain).
 *
 * Law (`KnotLedger.sync`: a member's part is reused while its inputs are the same objects; memory/
 * README.md "Knots"): the join is the same object while its sources are, and a new one once a view
 * is added or released, so reuse never keeps a stale set.
 */
import { expect, it } from "vitest";
import { StatementRules } from "../exec/statement-rules.js";
import { NO_RULES } from "../write/test-support.js";
import { StorageCore } from "./storage-core.js";

it("keeps a statement's pin set while its views are the same", async () => {
  const core = await new StorageCore(2).open();
  const path = core.harness.path;
  let tx: Awaited<ReturnType<typeof path.begin>> | undefined;
  try {
    await core.execute("CREATE TABLE t (id INT)");
    await core.execute("INSERT INTO t VALUES (1)");
    tx = await path.begin();
    const lowered = core.lowerer.lower("INSERT INTO t VALUES (2)", core.context());
    if (lowered.kind !== "modify" || lowered.plan.root.op !== "modify")
      throw new Error("not a modification");
    const rules = new StatementRules(
      tx.catalog,
      lowered.plan.root.tableId,
      () => NO_RULES,
      lowered.plan.root,
    );
    const statement = tx.statement({ rules: () => NO_RULES, targets: rules.targets });
    const first = statement.readOwn();
    const a = statement.waitingHoldings().pins?.();
    const b = statement.waitingHoldings().pins?.();
    expect(a).toBeDefined();
    expect(b, "the same views: the same set").toBe(a);
    // Another view: another set, then that one while nothing changes.
    const second = statement.readOwn();
    const c = statement.waitingHoldings().pins?.();
    expect(c, "a view added: a new set").not.toBe(a);
    expect(statement.waitingHoldings().pins?.()).toBe(c);
    // A view released: a new set again, without its pin.
    second.release();
    const d = statement.waitingHoldings().pins?.();
    expect(d, "a view released: a new set").not.toBe(c);
    first.release();
  } finally {
    tx?.rollback();
    await core.close();
  }
  expect(core.harness.governor.usedBytes).toBe(0);
});
