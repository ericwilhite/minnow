/**
 * A key lookup of a write that is refused memory waits for room, as the write's row reads do.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5, next/memory/README.md): a statement that fits once a finite
 * holder releases waits and is served; its waits end with its cancellation. PostgreSQL's answer to
 * the statement decides what it ends with: 23505, 23503 or its rows.
 *
 * The keys lie in stored runs and no block of them is cached: another holder takes every free byte
 * just as the statement's lookup reads its block.
 */
import { afterEach, expect, it } from "vitest";
import { ConflictKind } from "../access/modify.js";
import { Governor, type Grant } from "../memory/governor.js";
import { need } from "./bytes.js";
import type { WritePathImpl } from "./engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locatedRowsOf,
  locators,
  rowsOf,
  rules,
  tableInput,
} from "./test-support.js";

const PENDING = Symbol("pending");
const within = <T>(work: Promise<T>, ms: number) =>
  Promise.race([
    work,
    new Promise<typeof PENDING>((resolve) => {
      setTimeout(() => {
        resolve(PENDING);
      }, ms);
    }),
  ]);

afterEach(() => {
  Governor.stallAfterMs = null;
});

/** The statement, the lookup it makes, and what PostgreSQL ends it with. */
const LOOKUPS = {
  "ON CONFLICT's key": "ended",
  "a duplicate key": "23505",
  "a child's parent": "ended",
  "a deleted parent's children": "23503",
} as const;
type Lookup = keyof typeof LOOKUPS;

const names = Object.keys(LOOKUPS) as Lookup[];
for (const lookup of names)
  for (const outcome of ["served", "cancelled"] as const)
    it(`${lookup}: the lookup waits beside another holder, then is ${outcome}`, async () => {
      Governor.stallAfterMs = 10_000;
      const h = new Harness("strict", "sim", 2, undefined, { merges: { mode: "off" } });
      const undo: Array<() => void> = [];
      let other: Grant | null = null;
      const release = () => {
        other?.close();
        other = null;
        for (const step of undo.splice(0)) step();
      };
      try {
        let path: WritePathImpl = await h.open();
        const create = async (name: string, extra: Parameters<typeof tableInput>[2]) => {
          let id = 0;
          await autocommit(path, async (s) => {
            const table = tableInput(name, [column("id", INT, false), column("p", INT)], extra);
            id = (await s.changeCatalog({ kind: "createTable", table })).id ?? 0;
          });
          return id;
        };
        const parent = await create("parent", {});
        const { primaryKey } = need(path.catalog.table(parent));
        const child = await create("child", {
          foreignKeys: [
            {
              name: "child_p",
              columns: [1],
              parentTableId: parent,
              parentIndexId: primaryKey ?? 0,
              onDelete: "noAction",
              onUpdate: "noAction",
              enforced: true,
            },
          ],
        });
        await autocommit(path, (s) =>
          s.table(parent).insert(batch(ints([1, 2, 3, 4]), ints([0, 0, 0, 0])), null),
        );
        await autocommit(path, (s) =>
          s.table(child).insert(batch(ints([1, 2]), ints([1, 2])), null),
        );
        await path.recycleLog();
        await path.quiesce();
        await h.close();

        // Reopened, nothing of the runs is cached. Armed, the first lookup takes what is free.
        let armed = false;
        let starved = 0;
        h.onSpace = (space) => {
          const read = space.read.bind(space);
          const peek = space.peek.bind(space);
          space.peek = (ref, options) => (armed ? null : peek(ref, options));
          space.read = (refs, options) => {
            const own = armed ? path.writerHoldings().grants : [];
            if (options.budget === own[0] && (new Error().stack ?? "").includes("RunReader")) {
              armed = false;
              starved++;
              for (const grant of own) {
                const idle = grant.held - grant.allocated - grant.loaned;
                if (idle > 0 && grant.allocate(idle))
                  undo.push(() => {
                    grant.free(idle);
                  });
              }
              // All that is free, and what the page cache gives up.
              other = h.governor.tryAdmit({
                label: "another holder",
                minimumBytes: 0,
                spillable: true,
              });
              if (other === null) throw new Error("the other holder");
              for (let bytes = h.governor.capBytes; bytes >= 1;)
                if (!other.tryGrow(bytes)) bytes = Math.floor(bytes / 2);
            }
            return read(refs, options);
          };
        };
        path = await h.open();
        const tx = await path.begin();
        const cancel = new AbortController();
        const statement = tx.statement({ rules, signal: cancel.signal });
        const out = {
          kinds: new Uint8Array(2),
          locators: new Float64Array(2),
          earlier: new Int32Array(2),
          indexIds: new Int32Array(2),
        };
        try {
          statement.waitHoldings = () => ({ grants: [], lent: path.writerHoldings() });
          const parents = (await locatedRowsOf(statement.view, parent)).map((row) => row.locator);
          const work = async () => {
            const rows = statement.table(lookup.startsWith("a child") ? child : parent);
            switch (lookup) {
              case "ON CONFLICT's key":
                await rows.conflicts(batch(ints([2, 9]), ints([5, 5])), [primaryKey ?? 0], out);
                break;
              case "a duplicate key":
                await rows.insert(batch(ints([2]), ints([5])), null);
                break;
              case "a child's parent":
                await rows.insert(batch(ints([7]), ints([3])), null);
                break;
              case "a deleted parent's children":
                await rows.delete(batch(locators(parents.slice(1, 2), parent)), null);
            }
            await statement.end();
          };
          armed = true;
          const write = work().then(
            () => "ended",
            (error: unknown) => (error as { sqlState?: string }).sqlState ?? String(error),
          );
          expect(await within(write, 300), "it waits beside the other holder").toBe(PENDING);
          expect(starved, "a lookup was refused memory").toBe(1);
          if (outcome === "served") {
            release();
            expect(await within(write, 5_000), "served once it releases").toBe(LOOKUPS[lookup]);
            if (lookup === "ON CONFLICT's key")
              expect([...out.kinds]).toEqual([ConflictKind.existing, ConflictKind.none]);
          } else {
            cancel.abort(new Error("cancelled by the test"));
            const ended = await within(write, 1_000);
            expect(ended, "cancellation ends the wait").not.toBe(PENDING);
            expect(ended).not.toBe(LOOKUPS[lookup]);
          }
        } finally {
          armed = false;
          release();
          statement.rollback();
          tx.rollback();
        }
        const view = path.pin();
        try {
          expect((await rowsOf(view, parent)).map(([id]) => id)).toEqual([1, 2, 3, 4]);
        } finally {
          view.release();
        }
        await autocommit(path, (s) => s.table(parent).insert(batch(ints([5]), ints([0])), null));
        expect(path.failure).toBeNull();
      } finally {
        release();
        await h.close();
      }
    }, 60_000);
