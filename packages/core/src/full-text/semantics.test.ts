/**
 * The ASCII scan in `tokenize` is an optimization of the general pipeline (well-formedness check,
 * NFKC, lowercase, `[\p{L}\p{N}]+` runs, CJK bigrams, 32-character tokens, 4,096 tokens a
 * document). The law is the general pipeline (`referenceTokenizeGeneral`), which defines tokenizer
 * version 1: every input must produce exactly its tokens, and exactly its errors.
 */
import { describe, expect, it } from "vitest";
import { assertWellFormedString } from "../block-format/unicode.js";
import { MAX_FTS_TOKENS_PER_DOCUMENT, MAX_INDEXED_STRING_CHARACTERS } from "./limits.js";
import { tokenize } from "./semantics.js";

const MAX_TOKEN_LENGTH = 32;
const TOKEN_RUN = /[\p{L}\p{N}]+/gu;
const CJK =
  /[\p{Script_Extensions=Han}\p{Script_Extensions=Hiragana}\p{Script_Extensions=Katakana}]/u;

function pushReferenceToken(tokens: string[], token: string): void {
  if (tokens.length >= MAX_FTS_TOKENS_PER_DOCUMENT) return;
  tokens.push(token.length > MAX_TOKEN_LENGTH ? token.slice(0, MAX_TOKEN_LENGTH) : token);
}

/** Independent reference implementation of the tokenizer v1 general pipeline. */
function referenceTokenizeGeneral(text: string): string[] {
  if (text.length > MAX_INDEXED_STRING_CHARACTERS) {
    throw new RangeError(
      `Full-text values cannot exceed ${String(MAX_INDEXED_STRING_CHARACTERS)} characters`,
    );
  }
  assertWellFormedString(text, "Full-text value");
  const tokens: string[] = [];
  const normalized = text.normalize("NFKC").toLowerCase();
  for (const match of normalized.matchAll(TOKEN_RUN)) {
    const run = match[0];
    if (!CJK.test(run)) {
      pushReferenceToken(tokens, run);
    } else {
      let start = 0;
      while (start < run.length) {
        const first = String.fromCodePoint(run.codePointAt(start) ?? 0);
        const isCjk = CJK.test(first);
        let end = start + first.length;
        let previous = first;
        let count = 1;
        while (end < run.length) {
          const current = String.fromCodePoint(run.codePointAt(end) ?? 0);
          if (CJK.test(current) !== isCjk) break;
          if (isCjk) pushReferenceToken(tokens, previous + current);
          previous = current;
          count++;
          end += current.length;
        }
        if (isCjk) {
          if (count === 1) pushReferenceToken(tokens, first);
        } else {
          pushReferenceToken(tokens, run.slice(start, end));
        }
        start = end;
      }
    }
    if (tokens.length >= MAX_FTS_TOKENS_PER_DOCUMENT) break;
  }
  return tokens;
}

/** A small deterministic generator (mulberry32), so a failure replays exactly. */
function prng(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

describe("full-text tokenizer ASCII scan", () => {
  it("classifies every ASCII character like the general pipeline, in every position", () => {
    for (let code = 0; code < 128; code++) {
      const c = String.fromCharCode(code);
      for (const text of [c, `a${c}`, `${c}B`, `a${c}B`, `Z9${c}${c}q`, `${c} ${c}`]) {
        expect(tokenize(text), JSON.stringify(text)).toEqual(referenceTokenizeGeneral(text));
      }
    }
  });

  it("lowercases, splits, and keeps digits and letters in one run", () => {
    expect(tokenize("Hello, World! USB-C 3.0 cable_x2")).toEqual([
      "hello",
      "world",
      "usb",
      "c",
      "3",
      "0",
      "cable",
      "x2",
    ]);
    expect(tokenize("")).toEqual([]);
    expect(tokenize(" \t\n--")).toEqual([]);
    expect(tokenize("trailingRUN")).toEqual(["trailingrun"]);
  });

  it("truncates long runs to 32 characters, capitals past the cut included", () => {
    const long = `${"a".repeat(31)}B${"c".repeat(10)}D`;
    expect(tokenize(long)).toEqual([`${"a".repeat(31)}b`]);
    expect(tokenize(long)).toEqual(referenceTokenizeGeneral(long));
    // The capital sits past the 32-character cut: the kept prefix is already lowercase.
    const late = `${"x".repeat(40)}Q tail`;
    expect(tokenize(late)).toEqual(["x".repeat(32), "tail"]);
    expect(tokenize(late)).toEqual(referenceTokenizeGeneral(late));
    for (const size of [31, 32, 33, 64, 65]) {
      const text = `${"M".repeat(size)} ${"7".repeat(size)}`;
      expect(tokenize(text), String(size)).toEqual(referenceTokenizeGeneral(text));
    }
  });

  it("stops at the per-document token cap exactly where the general pipeline does", () => {
    for (const extra of [-1, 0, 1, 500]) {
      const words = MAX_FTS_TOKENS_PER_DOCUMENT + extra;
      const text = Array.from({ length: words }, (_, i) => (i % 2 === 0 ? "Ab" : "c")).join(" ");
      expect(text.length).toBeLessThanOrEqual(MAX_INDEXED_STRING_CHARACTERS);
      const tokens = tokenize(text);
      expect(tokens).toEqual(referenceTokenizeGeneral(text));
      expect(tokens.length).toBe(Math.min(words, MAX_FTS_TOKENS_PER_DOCUMENT));
    }
  });

  it("matches the general pipeline on generated ASCII text", () => {
    const alphabet =
      "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 \t\n.,;:!?'\"-_/()[]{}@#$%^&*+=<>|~`\\\u0000\u007f";
    const random = prng(0x5eed_f7a5);
    for (let round = 0; round < 400; round++) {
      const length = Math.floor(random() * 200);
      // Skew some rounds towards long runs so truncation is reached.
      const letters = round % 5 === 0 ? 62 : alphabet.length;
      let text = "";
      for (let i = 0; i < length; i++) text += alphabet[Math.floor(random() * letters)] ?? "";
      expect(tokenize(text), JSON.stringify(text)).toEqual(referenceTokenizeGeneral(text));
    }
  });

  it("leaves any text with a non-ASCII code unit to the general pipeline", () => {
    for (const text of [
      "Crème brûlée",
      "ascii first then é",
      "é then ascii",
      "ＦＵＬＬwidth １２３",
      "İstanbul ǅ ß",
      "ﬁne ligature",
      "東京タワー tokyo tower",
      "a\u00a0b\u2003c",
      "x²y ½",
      "emoji 😀 mid",
      "\u0080",
    ]) {
      expect(tokenize(text), JSON.stringify(text)).toEqual(referenceTokenizeGeneral(text));
    }
    expect(tokenize("Crème brûlée")).toEqual(["crème", "brûlée"]);
    expect(tokenize("ＦＵＬＬ")).toEqual(["full"]);
  });

  it("raises the same errors: malformed UTF-16 and over-long values", () => {
    expect(() => referenceTokenizeGeneral("ok \ud800 lone")).toThrow();
    expect(() => tokenize("ok \ud800 lone")).toThrow();
    expect(() => tokenize("a".repeat(MAX_INDEXED_STRING_CHARACTERS + 1))).toThrow(RangeError);
    expect(tokenize("a ".repeat(MAX_INDEXED_STRING_CHARACTERS / 2))).toHaveLength(
      MAX_FTS_TOKENS_PER_DOCUMENT,
    );
  });
});
