/**
 * Verifies coalesced `LiveRows` identity transitions against an independent row-identity model
 * derived from the `LiveRows` contract (`next/live/rows.ts`):
 * - Every initial identity missing from the final row set emits `delete` at its initial key.
 * - Every initial identity present in the final row set at a different key emits `rekey` from its
 *   initial key to its final key.
 * - Every newly created identity present in the final row set emits `insert` at its final key.
 * - A deleted identity whose key is reused by a new row never collapses into a `rekey`.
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
        const original: Row[] =
          scenario === "swap" || scenario === "reuse destination"
            ? [
                { id: a, identity: "A" },
                { id: b, identity: "B" },
              ]
            : [{ id: a, identity: "A" }];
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
          } else {
            remove("A", 10);
            publish([{ id: b, identity: "N" }]);
          }
          if (updateNew && current.some((row) => row.identity === "N")) update("N", d, 30, 31);

          // Independent authority: net transition per logical row identity from `original` to `current`.
          const currentByIdentity = new Map(current.map((row) => [row.identity, row.id]));
          const expected: Array<{ type: string; identity: string; from?: number; to?: number }> =
            [];
          for (const [identity, from] of originals) {
            const to = currentByIdentity.get(identity);
            if (to === undefined) expected.push({ type: "delete", identity, from });
            else if (to !== from) expected.push({ type: "rekey", identity, from, to });
          }
          for (const [identity, to] of currentByIdentity) {
            if (!originals.has(identity)) expected.push({ type: "insert", identity, to });
          }

          // Exercise a different final order than accepted-effect order.
          const descending = random() < 0.5;
          const final = [...current].sort((x, y) => (descending ? y.id - x.id : x.id - y.id));
          const state = native.apply(final, version, { keyChanges: nativeNotices });
          const actual = state.changes
            .filter((change) => change.type !== "move" && change.type !== "update")
            .map((change) => {
              if (change.type === "delete")
                return { type: change.type, identity: change.previous.identity, from: change.key };
              if (change.type === "insert")
                return { type: change.type, identity: change.row.identity, to: change.row.id };
              return {
                type: change.type,
                identity: change.previous.identity,
                from: change.from,
                to: change.key,
              };
            });
          expect(actual.sort((x, y) => x.identity.localeCompare(y.identity))).toEqual(
            expected.sort((x, y) => x.identity.localeCompare(y.identity)),
          );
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
