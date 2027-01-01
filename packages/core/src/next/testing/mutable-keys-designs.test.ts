/**
 * The mutable-key histories reject every wrong design below. Each is the model with one rule broken,
 * put in the engine's place: what it answers is compared by the same code, over the same seeds, as
 * the engine's answers in mutable-keys-generated.test.ts. So a law that the comparison or the
 * generator could not see fails here, without any change to the engine.
 */
import { afterEach, expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { Draw, History, randomTables } from "./mutable-keys-history.test-support.js";
import {
  KeyModel,
  token,
  type Action,
  type Forward,
  type Key,
  type Outcome,
  type Row,
  keyOf,
  sure,
  withKey,
} from "./mutable-keys-model.test-support.js";
import { DAY, type Shaped } from "./mutable-keys-world.test-support.js";
import { ModelPeer, play, type Peer } from "./mutable-keys-play.test-support.js";
import { kindOf } from "./mutable-keys-world.test-support.js";

const RETENTION = 10 * DAY;
const DEFAULTS = [0x4d01, 0x4d02, 0x4d03] as const;
const DEFAULT_SET = new Set<number>(DEFAULTS);
const SEEDS = seedsFor("next-mutable-keys-designs", DEFAULTS);
// Default campaign runs 3 x 40 = 120 histories. Any non-default seed (a single MINNOW_SEED soak
// run, or a regression seed later recorded in regression-seeds.json) runs the full 120 histories
// so rare multi-way mutants are never starved and recorded soak failures always replay.
const historiesFor = (seed: number): number =>
  DEFAULT_SET.has(seed) && SEEDS.length > 1 ? 40 : 120;

/** Plays the histories against `peerOf` until one tells it apart from the rules. */
async function rejected(
  peerOf: (tables: readonly Shaped[]) => Peer,
): Promise<{ readonly histories: number; readonly why: string } | null> {
  let histories = 0;
  for (const seed of SEEDS) {
    const limit = historiesFor(seed);
    for (let k = 0; k < limit; k++) {
      histories++;
      const draw = new Draw(seed * 1000 + k);
      const tables = randomTables(draw);
      const model = new KeyModel(tables, RETENTION);
      const setting = {
        tables,
        input: (table: Shaped, key: Key) =>
          key.map((n, at) => kindOf(table, sure(table.key[at])).js(n)) as never,
        compact: () => Promise.resolve(),
      };
      try {
        await play(
          draw,
          tables,
          model,
          peerOf(tables),
          new History(setting, model, draw),
          { steps: 25, asked: 6 },
          { reach: () => undefined },
        );
      } catch (error) {
        const { name, message } = error as Error;
        if (name !== "AssertionError") throw error;
        return { histories, why: message };
      }
    }
  }
  return null;
}
const asPeer =
  (Design: typeof KeyModel) =>
  (tables: readonly Shaped[]): Peer =>
    new ModelPeer(new Design(tables, RETENTION));

let why = "";
afterEach(({ task }) => {
  if (process.env.MINNOW_SHOW_DESIGNS === "1") console.log(task.name, "\n  ", why);
});

it("the rules themselves pass", async () => {
  expect((await rejected(asPeer(KeyModel)))?.why).toBeUndefined();
});

class ExpiryIgnored extends KeyModel {
  protected override active(): boolean {
    return true;
  }
}
/** What 0.20.1 did: a chain is walked key by key, and a swap leaves the chain where it was. */
class KeyToKey extends KeyModel {
  protected override moveEnds(name: string, moved: ReadonlyMap<string, Key>): void {
    const kept = new Map(this.forwardsOf(name));
    super.moveEnds(name, moved);
    const all = this.forwardsOf(name);
    for (const [from, { to }] of kept)
      if (this.has(name, to)) all.set(from, { ...sure(all.get(from)), to });
  }
}
class FirstStepOnly extends KeyModel {
  protected override moveEnds(): void {
    // The end stays where the first rekey put it.
  }
  override current(name: string, key: Key): Key {
    return this.retired(name, key)?.to ?? key;
  }
}
class SwapLeavesReferences extends KeyModel {
  protected override acted(action: Action, from: Key, to: Key): Key | null {
    return action === "FOLLOW" && this.has("p", from) ? from : super.acted(action, from, to);
  }
}
class ForwardFromKeyInUse extends KeyModel {
  protected override retires(): boolean {
    return true;
  }
  protected override taken(): void {
    // The forward stays beside the row.
  }
  /** One step: a swap would lead round in a circle. */
  override current(name: string, key: Key): Key {
    return this.retired(name, key)?.to ?? key;
  }
}
class RetiredKeyIsFree extends KeyModel {
  protected override takes(name: string, key: Key): boolean {
    return this.has(name, key);
  }
}
class ReferenceKeepsOldKey extends KeyModel {
  override current(name: string, key: Key): Key {
    const forward = this.retired(name, key);
    return forward === null ? key : this.current(name, forward.to);
  }
}
class DeleteDropsForwards extends KeyModel {
  override retired(name: string, key: Key): Forward | null {
    const forward = super.retired(name, key);
    return forward !== null && this.has(name, forward.to) ? forward : null;
  }
}
/** ON CONFLICT on another unique column, where a row with a retired key conflicts with none there. */
abstract class OtherConflict extends KeyModel {
  protected abstract instead(name: string, row: Row, conflict: string): Row | null;
  override insert(
    name: string,
    given: readonly Row[],
    conflict: "refuse" | "skip" | "replace" = "refuse",
    guard: (row: Row) => boolean = () => true,
    on: string | null = null,
  ): Outcome {
    if (on === null) return super.insert(name, given, conflict, guard);
    const rows = given.flatMap((row) => {
      const free = !this.all(name).some((one) => one[on] !== null && one[on] === row[on]);
      const old = this.retired(name, sure(keyOf(row, this.table(name).key))) !== null;
      const next = free && old ? this.instead(name, row, conflict) : row;
      return next === null ? [] : [next];
    });
    return super.insert(name, rows, conflict, guard, on);
  }
}
/** What 0.20.1 did. */
class StoredUnderCurrentKey extends OtherConflict {
  protected override instead(name: string, row: Row, conflict: string): Row {
    const { key } = this.table(name);
    const current = this.current(name, sure(keyOf(row, key)));
    return conflict === "replace" && !this.has(name, current) ? withKey(row, key, current) : row;
  }
}
class SkippedWhateverTheTarget extends OtherConflict {
  protected override instead(_name: string, row: Row, conflict: string): Row | null {
    return conflict === "skip" ? null : row;
  }
}
class RetentionReadAgain extends KeyModel {
  protected override active(forward: Forward): boolean {
    return this.now < forward.until - RETENTION + this.retention;
  }
}

it.each([
  ["expiry is ignored", ExpiryIgnored],
  ["a forward goes from key to key, so a swap misleads it", KeyToKey],
  ["only one step of a chain is followed", FirstStepOnly],
  ["references are not moved when the old key stays in use", SwapLeavesReferences],
  ["a key still in use gets a forward", ForwardFromKeyInUse],
  ["a retired key can be inserted", RetiredKeyIsFree],
  ["a key that contains its reference is not followed through it", ReferenceKeepsOldKey],
  ["a forward ends with its row", DeleteDropsForwards],
  ["a changed retention changes stored forwards", RetentionReadAgain],
  ["DO UPDATE on another column stores a row under its current key", StoredUnderCurrentKey],
  ["DO NOTHING on another column skips a retired key", SkippedWhateverTheTarget],
] as const)("rejects a design where %s", async (_, Design) => {
  const found = await rejected(asPeer(Design));
  why = `${String(found?.histories)}: ${found?.why.slice(0, 200) ?? "not rejected"}`;
  expect(found).not.toBeNull();
});

/** Designs that answer wrongly without storing anything wrong. */
class WrongPeer extends ModelPeer {
  constructor(tables: readonly Shaped[]) {
    super(new KeyModel(tables, RETENTION));
  }
}
class NotEqualComparesAsGiven extends WrongPeer {
  override found(asked: Parameters<Peer["found"]>[0]): Promise<readonly number[]> {
    if (!["<>", "tuple <>"].includes(asked.form.name)) return super.found(asked);
    const { table, columns, a } = asked;
    return Promise.resolve(
      this.model
        .all(table.name)
        .filter((row) => {
          const cells = columns.map((column) => row[column]);
          return !cells.includes(null) && token(cells as number[]) !== token(a);
        })
        .map((row) => sure(row.n))
        .sort((x, y) => x - y),
    );
  }
}
class ForwardOutlivesRollback extends WrongPeer {
  protected override undo(saved: ReturnType<KeyModel["save"]>): void {
    const kept = [...this.model.forwards].map(([name, all]) => [name, new Map(all)] as const);
    super.undo(saved);
    for (const [name, all] of kept) this.model.forwards.set(name, all);
  }
}
/** The forward is written after the commit, and a crash comes between them. */
class ForwardInItsOwnCommit extends WrongPeer {
  #before: Map<string, Map<string, Forward>> | null = null;
  override run(step: Parameters<Peer["run"]>[0]): ReturnType<Peer["run"]> {
    this.#before = new Map([...this.model.forwards].map(([name, all]) => [name, new Map(all)]));
    return super.run(step);
  }
  override reopen(...given: Parameters<Peer["reopen"]>): Promise<void> {
    if (given[0] !== "close" && this.#before !== null)
      for (const [name, all] of this.#before) this.model.forwards.set(name, all);
    return super.reopen(...given);
  }
}
class ListFollowsOneMember extends WrongPeer {
  override found(asked: Parameters<Peer["found"]>[0]): Promise<readonly number[]> {
    const { table, columns, a, b } = asked;
    const follows = token(this.model.compared(table.name, columns, a)) !== token(a);
    // Only the first retired member is followed; the other compares as given.
    const lone = follows && ["IN", "= ANY"].includes(asked.form.name);
    return super.found(lone && !this.model.has(table.name, b) ? { ...asked, b: a } : asked);
  }
}

it.each([
  ["<> is not the complement of =", NotEqualComparesAsGiven],
  ["a rollback leaves the forward", ForwardOutlivesRollback],
  ["the forward is not in the commit of its rekey", ForwardInItsOwnCommit],
  ["a list follows one retired member", ListFollowsOneMember],
] as const)("rejects a design where %s", async (_, Design) => {
  const found = await rejected((tables) => new Design(tables));
  why = `${String(found?.histories)}: ${found?.why.slice(0, 200) ?? "not rejected"}`;
  expect(found).not.toBeNull();
});
