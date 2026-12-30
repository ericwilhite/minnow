/**
 * Every format decoder's catch-all turns an unexpected failure into `ManifestCorruptionError`, but
 * refuses a newer build's format (`DurableFormatError`: an unknown encoding or catalog feature) as
 * itself: the owner reports it as `unsupported-format`, not `corruption`. The group-root view and
 * the group-aggregate decoder read no versioned field of their own today, so no stored byte reaches
 * that branch: a collaborator inside each `try` is made to throw instead, pinning the contract for
 * the day one does.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import type { ColumnChunk } from "./manifest.js";
import type { ByteBudget } from "../storage/extents.js";

const inject = vi.hoisted(() => ({
  byteReader: null as Error | null,
  header: null as Error | null,
}));

vi.mock("./bytes.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./bytes.js")>();
  class ByteReader extends actual.ByteReader {
    constructor(bytes: Uint8Array) {
      const error = inject.byteReader;
      inject.byteReader = null;
      if (error !== null) throw error;
      super(bytes);
    }
  }
  return { ...actual, ByteReader };
});

vi.mock("../durable-format.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../durable-format.js")>();
  return {
    ...actual,
    requireHeader: (...args: Parameters<typeof actual.requireHeader>) => {
      const error = inject.header;
      inject.header = null;
      if (error !== null) throw error;
      actual.requireHeader(...args);
    },
  };
});

const { DurableFormatError, UnsupportedCatalogError, UnsupportedEncodingError } =
  await import("../errors.js");
const { ManifestCorruptionError } = await import("./bytes.js");
const { tryDecodeGroupRootView } = await import("./manifest-codec.js");
const { decodeGroupAggregateRecord } = await import("./group-aggregate.js");

function budget(): ByteBudget & { held: number } {
  return {
    held: 0,
    allocate(bytes: number) {
      this.held += bytes;
      return true;
    },
    free(bytes: number) {
      this.held -= bytes;
    },
  };
}

const refusals = [
  ["UnsupportedEncodingError", () => new UnsupportedEncodingError("run", 9, [1, 2])],
  ["UnsupportedCatalogError", () => new UnsupportedCatalogError("future")],
  ["DurableFormatError", () => new DurableFormatError("A newer stored format")],
] as const;

const decoders = [
  {
    name: "tryDecodeGroupRootView",
    arm: (error: Error) => (inject.byteReader = error),
    decode: (b: ByteBudget) => tryDecodeGroupRootView(new Uint8Array(64), b),
  },
  {
    name: "decodeGroupAggregateRecord",
    arm: (error: Error) => (inject.header = error),
    decode: (b: ByteBudget) =>
      decodeGroupAggregateRecord(new Uint8Array(108), 1, {} as ColumnChunk, b),
  },
] as const;

afterEach(() => {
  inject.byteReader = null;
  inject.header = null;
});

describe.each(decoders)("$name", ({ arm, decode }) => {
  it.each(refusals)("refuses a %s as itself, never as corruption", (_, make) => {
    const refusal = make();
    const b = budget();
    arm(refusal);
    let caught: unknown;
    try {
      decode(b);
    } catch (error) {
      caught = error;
    }
    expect(caught).toBe(refusal);
    expect(caught).not.toBeInstanceOf(ManifestCorruptionError);
    expect(b.held).toBe(0);
  });

  it("still reports any other failure inside the decoder as corruption", () => {
    const b = budget();
    arm(new TypeError("unexpected"));
    expect(() => decode(b)).toThrow(ManifestCorruptionError);
    expect(b.held).toBe(0);
  });
});
