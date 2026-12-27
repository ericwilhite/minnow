/**
 * Verifies coalesced `LiveRows` changes against an independent row-identity model.
 *
 * Law: docs, offline sync and rekeying ("Keyed diffs").
 * - Applied in order to the last rows, the changes always give the new ones: none names a key that
 *   is not there, or puts a row on a key that still is.
 * - A row that has a new key is one `rekey`, and only when the last rows did not show that key. So a
 *   swap has none: each key stays and gets another row.
 * - A deleted row whose key a new row takes never becomes a `rekey`.
 *
 * Limit: of a chain (1 to 2, 2 to 3) the law does not say whether the row that gives up key 2 is a
 * `rekey`, as the result still shows key 2. Both answers pass, if they can be applied in order.
 */
import { afterAll, expect, it } from "vitest";
import { seedsFor, mulberry32 } from "../../testing/seeds.js";
import { createReach, LIVE_IDENTITY_REACH } from "../../testing/reach.js";
import { LiveRows, type RowKeyChange as KeyChange } from "./rows.js";

interface Row {
  id: number;
  identity: string;
}

const reach = createReach("next-live-row-identity", LIVE_IDENTITY_REACH);
afterAll(() => reach.assertReached());

for (const seed of seedsFor("next-live-row-identity", [8868, 8869]))
  for (const scenario of [
    "reuse source",
    "reuse destination",
    "retire chain",
    "swap",
    "chain",
    "shift",
    "unrelated",
  ] as const)
    for (const updateNew of [false, true]) {
      it(`matches identity model for ${scenario} new-hop=${String(updateNew)} seed=${String(seed)}`, () => {
        reach.beginHistory();
        const random = mulberry32(seed),
          a = 1 + Math.floor(random() * 50),
          b = a + 100,
          c = b + 100,
          d = c + 100;
        const held: Partial<Record<typeof scenario, number>> = {
          "reuse destination": 2,
          swap: 2,
          chain: 2,
          shift: 3,
        };
        const original: Row[] = [
          { id: a, identity: "A" },
          { id: b, identity: "B" },
          { id: c, identity: "C" },
        ].slice(0, held[scenario] ?? 1);
        let current = original;
        let version = 1;
        const nativeNotices: KeyChange[] = [];
        const originals = new Map(original.map((row) => [row.identity, row.id]));
        let bytes = 0;
        const native = new LiveRows<Row>(
          {
            allocate(n) {
              bytes += n;
              return true;
            },
            free(n) {
              bytes -= n;
            },
          },
          "id",
          { table: "t" },
        );
        native.apply(original, 1);
        const publish = (rows: Row[], notice?: KeyChange) => {
          current = rows;
          version++;
          if (notice) nativeNotices.push(notice);
        };
        const update = (identity: string, to: number, fromRowId: number, toRowId: number) => {
          const old = current.find((row) => row.identity === identity);
          if (!old) throw new Error("Missing old identity");
          publish(
            current.map((row) => (row === old ? { ...row, id: to } : row)),
            { table: "t", from: old.id, to, fromRowId, toRowId },
          );
        };
        const remove = (identity: string, rowId: number) => {
          const old = current.find((row) => row.identity === identity);
          if (!old) throw new Error("Missing old identity");
          publish(
            current.filter((row) => row !== old),
            {
              table: "t",
              kind: "delete",
              from: old.id,
              to: old.id,
              fromRowId: rowId,
              toRowId: rowId,
            },
          );
        };
        try {
          if (scenario === "reuse source") {
            update("A", b, 10, 11);
            publish([...current, { id: a, identity: "N" }]);
          } else if (scenario === "reuse destination") {
            remove("B", 20);
            update("A", b, 10, 11);
            if (updateNew) publish([...current, { id: a, identity: "N" }]);
          } else if (scenario === "retire chain") {
            update("A", b, 10, 11);
            remove("A", 11);
            publish([{ id: b, identity: "N" }]);
          } else if (scenario === "swap") {
            update("A", c, 10, 11);
            update("B", a, 20, 21);
            update("A", b, 11, 12);
          } else if (scenario === "chain" || scenario === "shift") {
            // The last row makes room for the one before it.
            if (scenario === "shift") update("C", d, 30, 31);
            update("B", c, 20, 21);
            update("A", b, 10, 11);
          } else {
            remove("A", 10);
            publish([{ id: b, identity: "N" }]);
          }
          if (updateNew && current.some((row) => row.identity === "N")) update("N", d, 30, 31);

          // Exercise a different final order than accepted-effect order.
          const descending = random() < 0.5;
          const final = [...current].sort((x, y) => (descending ? y.id - x.id : x.id - y.id));
          const state = native.apply(final, version, { keyChanges: nativeNotices });
          const shown = new Map(original.map((row) => [row.id, row]));
          const take = (key: unknown, previous: Row): void => {
            expect(shown.get(key as number)).toEqual(previous);
            shown.delete(key as number);
          };
          const put = (row: Row): void => {
            expect(shown.has(row.id), `a row on key ${String(row.id)}`).toBe(false);
            shown.set(row.id, row);
          };
          const rekeyed = new Map<string, readonly [unknown, unknown]>();
          for (const change of state.changes)
            if (change.type === "insert") put(change.row);
            else if (change.type === "delete") take(change.key, change.previous);
            else if (change.type === "update") {
              take(change.row.id, change.previous);
              put(change.row);
            } else if (change.type === "rekey") {
              take(change.from, change.previous);
              put(change.row);
              expect(change.row.identity).toBe(change.previous.identity);
              rekeyed.set(change.row.identity, [change.from, change.key]);
            }
          const byKey = (rows: Iterable<Row>): Row[] => [...rows].sort((x, y) => x.id - y.id);
          expect(byKey(shown.values())).toEqual(byKey(final));

          const keys = new Set(originals.values());
          for (const [identity, from] of originals) {
            const to = final.find((row) => row.identity === identity)?.id;
            const moved = to !== undefined && to !== from && !keys.has(to);
            const taker = final.find((row) => row.id === from)?.identity;
            // The chain of the limit above: another of the last rows has the key now.
            if (moved && taker !== undefined && originals.has(taker) && !rekeyed.has(identity))
              continue;
            expect(rekeyed.get(identity), identity).toEqual(moved ? [from, to] : undefined);
          }
          expect(
            state.changes.filter((change) => "previous" in change).map((change) => change.previous),
          ).toHaveLength(
            new Set(
              state.changes
                .filter((change) => "previous" in change)
                .map((change) => change.previous),
            ).size,
          );
          expect(state.rows).toEqual(final);
          reach.reach(scenario);
          if (current.some((row) => row.identity === "N"))
            reach.reach(updateNew ? "new identity hop" : "new identity insert");
        } finally {
          native.close();
        }
        expect(bytes).toBe(0);
        reach.reach("zero charges");
      });
    }
