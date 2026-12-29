/**
 * Verifies coalesced `LiveRows` changes against an independent row-identity model.
 *
 * Law: docs, offline sync and rekeying ("Keyed diffs").
 * - Applied in order to the last rows, the changes always give the new ones: none names a key that
 *   is not there, or puts a row on a key that still is.
 * - A row that has a new key is one `rekey`, and only when the last rows did not show that key. So a
 *   swap has none: each key stays and gets another row.
 * - An old key names the row that has its current key now. So after a row got a new key and was
 *   deleted, another row that takes that key continues it. No delete is told, and a deleted row
 *   whose key was never changed has no `rekey`.
 * - A row that is merged into another one is deleted, and the other one goes on, also under a new key.
 * - Without key forwards an old key names nothing: a row that takes the key of a deleted row is still
 *   the row it was.
 *
 * Limit: of a chain (1 to 2, 2 to 3) the law does not say whether the row that gives up key 2 is a
 * `rekey`, as the result still shows key 2. Both answers pass, if they can be applied in order.
 */
import { afterAll, expect, it } from "vitest";
import { seedsFor, mulberry32 } from "../../testing/seeds.js";
import { createReach, LIVE_IDENTITY_REACH } from "../../testing/reach.js";
import type { KeyChange } from "../owner/api.js";
import { LiveRows } from "./rows.js";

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
    "merge",
    "take over",
    "take over without forwards",
    "take over a new key without forwards",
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
          merge: 2,
          "take over": 2,
          "take over without forwards": 2,
          "take over a new key without forwards": 2,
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
        /** Who has the key that a deleted row got, by that row. */
        const continued = new Map<string, string>();
        /** Rows that go on as another one. */
        const became = new Set<string>();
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
        const update = (identity: string, to: number) => {
          const old = current.find((row) => row.identity === identity);
          if (!old) throw new Error("Missing old identity");
          publish(
            current.map((row) => (row === old ? { ...row, id: to } : row)),
            { table: "t", from: old.id, to },
          );
        };
        const remove = (identity: string) => {
          const old = current.find((row) => row.identity === identity);
          if (!old) throw new Error("Missing old identity");
          publish(current.filter((row) => row !== old));
        };
        try {
          if (scenario === "reuse source") {
            update("A", b);
            publish([...current, { id: a, identity: "N" }]);
          } else if (scenario === "reuse destination") {
            remove("B");
            update("A", b);
            if (updateNew) publish([...current, { id: a, identity: "N" }]);
          } else if (scenario === "retire chain") {
            update("A", b);
            remove("A");
            publish([{ id: b, identity: "N" }]);
            continued.set("A", "N");
          } else if (scenario === "swap") {
            update("A", c);
            update("B", a);
            update("A", b);
          } else if (scenario === "chain" || scenario === "shift") {
            // The last row makes room for the one before it.
            if (scenario === "shift") update("C", d);
            update("B", c);
            update("A", b);
          } else if (scenario === "merge") {
            remove("A");
            nativeNotices.push({ table: "t", from: a, to: b });
            update("B", d);
          } else if (scenario === "take over") {
            remove("B");
            update("A", b);
            update("A", d);
            continued.set("B", "A");
            became.add("A");
          } else if (scenario === "take over without forwards") {
            remove("B");
            update("A", b);
            update("A", d);
          } else if (scenario === "take over a new key without forwards") {
            update("A", c);
            remove("A");
            update("B", c);
          } else {
            remove("A");
            publish([{ id: b, identity: "N" }]);
          }
          if (updateNew && current.some((row) => row.identity === "N")) update("N", d);

          // Exercise a different final order than accepted-effect order.
          const descending = random() < 0.5;
          const final = [...current].sort((x, y) => (descending ? y.id - x.id : x.id - y.id));
          const state = native.apply(
            final,
            version,
            scenario.endsWith("without forwards")
              ? { rekeys: nativeNotices }
              : { keyChanges: nativeNotices },
          );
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
              const { identity } = change.previous;
              expect(change.row.identity).toBe(continued.get(identity) ?? identity);
              rekeyed.set(identity, [change.from, change.key]);
            }
          const byKey = (rows: Iterable<Row>): Row[] => [...rows].sort((x, y) => x.id - y.id);
          expect(byKey(shown.values())).toEqual(byKey(final));

          const keys = new Set(originals.values());
          for (const [identity, from] of originals) {
            const now = continued.get(identity) ?? identity;
            const to = final.find((row) => row.identity === now)?.id;
            const moved = to !== undefined && to !== from && !keys.has(to) && !became.has(identity);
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
