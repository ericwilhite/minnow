/** The plan of a DELETE's foreign-key actions where SQL cannot make the tables: keys in a cycle. */
import { expect, it } from "vitest";
import type { ForeignKeyDef, TableDef } from "../access/catalog.js";
import type { Catalog } from "./catalog.js";
import { canBatchSetNull, deletePlan, keysOfParent } from "./referential-order.js";

const table = (
  id: number,
  keys: ReadonlyArray<readonly [id: number, parent: number, mode: ForeignKeyDef["onDelete"]]>,
): TableDef =>
  ({
    id,
    columns: [1, 2, 3].map((column) => ({ id: column, nullable: true, generatedSql: null })),
    indexes: [{ id: id * 10, columnIds: [1] }],
    checks: [],
    foreignKeys: keys.map(([key, parentTableId, onDelete], k) => ({
      id: key,
      columnIds: [k + 2],
      parentTableId,
      parentIndexId: parentTableId * 10,
      supportIndexId: 1,
      enforced: true,
      onDelete,
      onUpdate: "follow",
    })),
  }) as unknown as TableDef;
const catalog = (...tables: TableDef[]): Catalog => ({ tables }) as unknown as Catalog;

it("ends on a cycle of tables", () => {
  const cascades = catalog(table(1, [[1, 2, "cascade"]]), table(2, [[2, 1, "cascade"]]));
  expect(deletePlan(cascades, [1])).toEqual({
    ordered: false,
    writes: true,
    refusals: 0,
    refusing: new Set(),
    asksFirst: false,
  });
  // Both the statement and the cascade that comes round reach table 1, whose rows key 3 asks for.
  const asked = catalog(
    table(1, [
      [1, 2, "cascade"],
      [3, 2, "restrict"],
    ]),
    table(2, [[2, 1, "cascade"]]),
  );
  expect(deletePlan(asked, [1])).toMatchObject({ ordered: true, refusals: 1 });
});

it("takes the keys of a parent in the order they were made, not by table", () => {
  const keys = keysOfParent(
    catalog(
      table(1, []),
      table(2, [[9, 1, "cascade"]]),
      table(3, [
        [8, 1, "restrict"],
        [4, 1, "cascade"],
      ]),
    ),
    1,
  );
  expect(keys.map(({ fk }) => fk.id)).toEqual([4, 8, 9]);
});

it("only batches ON DELETE SET NULL when it cannot fail or alias another key", () => {
  const base = table(2, [
    [1, 1, "setNull"],
    [2, 1, "noAction"],
  ]);
  const [fk1, fk2] = base.foreignKeys;
  if (fk1 === undefined || fk2 === undefined) throw new Error("missing fixture keys");
  const both = [fk1, fk2];
  expect(canBatchSetNull(base, fk1, both)).toBe(true);
  expect(canBatchSetNull(base, fk2, both)).toBe(false);

  // NOT NULL on the FK column: cannot batch.
  const notNullChild = {
    ...base,
    columns: base.columns.map((c) => (c.id === 2 ? { ...c, nullable: false } : c)),
  } as unknown as TableDef;
  expect(canBatchSetNull(notNullChild, fk1, both)).toBe(false);

  // CHECK referencing the FK column: cannot batch.
  const checkedChild = {
    ...base,
    checks: [{ id: 1, name: "chk", columnIds: [2] }],
  } as unknown as TableDef;
  expect(canBatchSetNull(checkedChild, fk1, both)).toBe(false);

  // Generated column in a UNIQUE index: cannot batch (could map NULL to a constant).
  const genUniqueChild = {
    ...base,
    columns: [...base.columns, { id: 4, nullable: true, generatedSql: "COALESCE(c2, 0)" }],
    indexes: [...base.indexes, { id: 99, columnIds: [4], unique: true }],
  } as unknown as TableDef;
  expect(canBatchSetNull(genUniqueChild, fk1, both)).toBe(false);

  // Sibling key sharing a column: cannot batch.
  const sharedFk2 = { ...fk2, columnIds: [2] };
  expect(canBatchSetNull(base, fk1, [fk1, sharedFk2])).toBe(false);
});
