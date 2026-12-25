/** The plan of a DELETE's foreign-key actions where SQL cannot make the tables: keys in a cycle. */
import { expect, it } from "vitest";
import type { ForeignKeyDef, TableDef } from "../access/catalog.js";
import type { Catalog } from "./catalog.js";
import { deletePlan, keysOfParent } from "./referential-order.js";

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
