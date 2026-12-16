import { describe, expect, it } from "vitest";
import {
  LiveRows,
  applyLiveRowsMeasured,
  cloneLiveValue,
  liveValueBytes,
  measureLiveRows,
} from "./rows.js";

function trackedBudget() {
  let bytes = 0;
  return {
    budget: {
      allocate(n: number) {
        bytes += n;
        return true;
      },
      free(n: number) {
        bytes -= n;
        expect(bytes).toBeGreaterThanOrEqual(0);
      },
    },
    used: () => bytes,
  };
}

describe("LiveRows fast paths and key-token edge cases", () => {
  it("distinguishes -0 from +0 and mixed scalar key types without collision", () => {
    const { budget, used } = trackedBudget();
    type MixedKey = number | string | boolean | bigint | Date;
    const rows = new LiveRows<{ id: MixedKey; label: string }>(budget, "id");
    try {
      const d0 = new Date(0);
      const first = rows.apply(
        [
          { id: -0, label: "neg-zero" },
          { id: 0, label: "pos-zero" },
          { id: 1, label: "num-1" },
          { id: "1", label: "str-1" },
          { id: 1n, label: "big-1" },
          { id: true, label: "bool-true" },
          { id: d0, label: "date-0" },
        ],
        1,
      );
      expect(first.rows).toHaveLength(7);

      // Updating only -0 preserves all other row identities.
      const second = rows.apply(
        [
          { id: -0, label: "neg-zero-updated" },
          { id: 0, label: "pos-zero" },
          { id: 1, label: "num-1" },
          { id: "1", label: "str-1" },
          { id: 1n, label: "big-1" },
          { id: true, label: "bool-true" },
          { id: new Date(0), label: "date-0" },
        ],
        2,
      );
      expect(second.changes).toHaveLength(1);
      expect(second.changes[0]).toMatchObject({ type: "update", index: 0 });
      for (let i = 1; i < 7; i++) {
        expect(second.rows[i]).toBe(first.rows[i]);
      }

      // Deleting the Date key and inserting a new Date key works cleanly without stale Date tokens.
      const third = rows.apply(
        [
          { id: -0, label: "neg-zero-updated" },
          { id: 0, label: "pos-zero" },
          { id: 1, label: "num-1" },
          { id: "1", label: "str-1" },
          { id: 1n, label: "big-1" },
          { id: true, label: "bool-true" },
          { id: new Date(5000), label: "date-5000" },
        ],
        3,
      );
      expect(third.changes.map((c) => c.type)).toEqual(["delete", "insert"]);
    } finally {
      rows.close();
    }
    expect(used()).toBe(0);
  });

  it("handles known-columns fast path and falls back safely when columns change", () => {
    const { budget, used } = trackedBudget();
    const rows = new LiveRows<{ id: number; a: string; b: number; c?: null }>(budget, "id");
    try {
      const input1 = [
        { id: 1, a: "x", b: 10 },
        { id: 2, a: "y", b: 20 },
      ];
      const s1 = applyLiveRowsMeasured(rows, input1, 1, {
        measured: measureLiveRows(input1, true),
        columns: ["id", "a", "b"],
      });

      const input2 = [
        { id: 1, a: "x", b: 10 },
        { id: 2, a: "y", b: 21 },
      ];
      const s2 = applyLiveRowsMeasured(rows, input2, 2, {
        measured: measureLiveRows(input2, true),
        columns: ["id", "a", "b"],
      });
      expect(s2.rows[0]).toBe(s1.rows[0]);
      expect(s2.rows[1]).not.toBe(s1.rows[1]);
      expect(s2.changes).toHaveLength(1);

      // Schema change adds column `c` with undefined or extra field; fast path must fall back.
      const input3 = [
        { id: 1, a: "x", b: 10, c: null },
        { id: 2, a: "y", b: 21, c: null },
      ];
      const s3 = applyLiveRowsMeasured(rows, input3, 3, {
        measured: measureLiveRows(input3, true),
        columns: ["id", "a", "b", "c"],
      });
      expect(s3.rows[0]).not.toBe(s2.rows[0]);
      expect(s3.changes).toHaveLength(2);
    } finally {
      rows.close();
    }
    expect(used()).toBe(0);
  });

  it("clones __proto__ own data properties safely without prototype pollution", () => {
    const row: Record<string, unknown> = { id: 1 };
    Object.defineProperty(row, "__proto__", {
      value: { polluted: true },
      enumerable: true,
      writable: true,
      configurable: true,
    });
    const cloned = cloneLiveValue(row);
    expect(Object.getPrototypeOf(cloned)).toBe(Object.prototype);
    expect(Object.hasOwn(cloned, "__proto__")).toBe(true);
    expect(Object.getOwnPropertyDescriptor(cloned, "__proto__")?.value).toEqual({
      polluted: true,
    });
    expect(({} as Record<string, unknown>).polluted).toBeUndefined();
  });

  it("keeps trusted and untrusted row measurement conservatively aligned", () => {
    const sample = [
      {
        id: 1,
        name: "alpha",
        big: 9007199254740993n,
        flag: true,
        nested: [1, "x"],
        bin: Uint8Array.of(1, 2, 3),
      },
      { id: 2, name: "beta", big: 0n, flag: false, nested: [], bin: Uint8Array.of() },
    ];
    const untrusted = measureLiveRows(sample, false);
    const trusted = measureLiveRows(sample, true);
    expect(trusted.total).toBeGreaterThanOrEqual(liveValueBytes(sample));
    expect(untrusted.total).toBeGreaterThanOrEqual(liveValueBytes(sample));
    expect(trusted.perRow.length).toBe(untrusted.perRow.length);
    for (let i = 0; i < trusted.perRow.length; i++) {
      expect(trusted.perRow[i]).toBeGreaterThanOrEqual(untrusted.perRow[i] ?? 0);
    }
  });
});
