/**
 * Shared compiler keeps BEGIN / START TRANSACTION / SET TRANSACTION mode items ordered with
 * duplicates intact (1.0 execution is verified against PostgreSQL in
 * `next/testing/transaction-mode-items.test.ts`).
 */
import { expect, it } from "vitest";
import { compileStatement } from "./query.js";

it("keeps compiled mode arrays ordered and duplicate items intact", () => {
  for (const command of ["BEGIN", "START TRANSACTION", "SET TRANSACTION"])
    for (const separator of [", ", " "]) {
      const sql =
        command +
        " " +
        [
          "READ ONLY",
          "READ WRITE",
          "ISOLATION LEVEL READ COMMITTED",
          "DEFERRABLE",
          "READ ONLY",
          "NOT DEFERRABLE",
          "ISOLATION LEVEL REPEATABLE READ",
        ].join(separator);
      const statement = compileStatement(sql);
      const items =
        statement.kind === "transaction"
          ? statement.modes
          : statement.kind === "set"
            ? statement.transactionModes
            : undefined;
      expect(items, sql).toEqual([
        { kind: "access", readOnly: true },
        { kind: "access", readOnly: false },
        { kind: "isolation", level: "read committed" },
        { kind: "deferrable", deferrable: true },
        { kind: "access", readOnly: true },
        { kind: "deferrable", deferrable: false },
        { kind: "isolation", level: "repeatable read" },
      ]);
    }
});
