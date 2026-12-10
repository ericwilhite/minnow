/** GroupWriter's dictionary fallback must not disable plentiful-memory certified routes. */
import fc from "fast-check";
import { expect, it, onTestFinished } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, WRITE_DICTIONARY_PREFLIGHT_REACH } from "../../testing/reach.js";
import { Governor, type Grant } from "../memory/governor.js";
import { MemoryExtentSpace } from "../page/memory-extents.js";
import { GroupWriter, groupWriterMinimum } from "../page/writer.js";
import { readChunk, sameValue, vectorOf } from "../page/test-support.js";
import { MetadataBudget } from "./budget.js";
import { TEXT } from "./test-support.js";

for (const seed of seedsFor("next-write-dictionary-preflight", [47239, 47240]))
  it(`prepays optional dictionaries or falls back before emitting (seed ${String(seed)})`, async () => {
    const reach = createReach("native dictionary preflight", WRITE_DICTIONARY_PREFLIGHT_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 64, max: 4096 }),
        fc.integer({ min: 1, max: 8 }),
        fc.integer({ min: 8, max: 32 }),
        fc.constantFrom("plenty", "blocked", "reclaimed", "shared"),
        // "paired": five-byte keys, each twice in a row, so the dictionary resizes many times.
        fc.constantFrom("cycle", "paired"),
        async (rows, distinct, width, mode, shape) => {
          // "shared": other resident metadata took the grant's prepaid surplus, the governor is free.
          const pressure = mode === "blocked" || mode === "reclaimed";
          reach.beginHistory();
          const encoder = new TextEncoder();
          const values = Array.from({ length: rows }, (_, i) =>
            i % 11 === 0
              ? null
              : encoder.encode(
                  shape === "paired"
                    ? String(10000 + Math.floor(i / 2))
                    : `é🚀:${String(i % distinct)}:${"x".repeat(width)}`,
                ),
          );
          const options = {
            columns: [
              {
                columnId: 1,
                type: TEXT,
                valueBytes: values.reduce((n, v) => n + (v?.length ?? 0), 0),
                maxValueBytes: Math.max(...values.map((v) => v?.length ?? 0)),
                dictionaryValueBytes: values.reduce((n, v) => n + (v?.length ?? 0), 0),
                largeValues: 0,
              },
            ],
            maxRows: rows,
          };
          const required = groupWriterMinimum(options),
            governor = new Governor(16 << 20),
            grant = await governor.admit({
              label: "dictionary group",
              minimumBytes: required,
              spillable: true,
            }),
            budget = new MetadataBudget(grant, () => 0, governor.capBytes),
            space = new MemoryExtentSpace(),
            writer = space.beginWrite("dictionary preflight");
          let competitor: Grant | undefined,
            shared = 0,
            optionalGrowth = false,
            grown = 0,
            dictionaryPeak: number | null = null,
            retained: Uint8Array | undefined,
            group: GroupWriter | undefined,
            emitting = false,
            firstAllocation = true,
            closing: Promise<void> | undefined;
          const optional = budget.tryAllocate.bind(budget);
          // A dictionary charge (the only caller that passes `grow`) never moves the working
          // peak: checked at the next charge and at the end, after the writer has counted it.
          const samePeak = () => {
            if (dictionaryPeak !== null && group)
              expect(group.peakWorkingBytes, "a dictionary charge counted as working").toBe(
                dictionaryPeak,
              );
            dictionaryPeak = null;
          };
          budget.tryAllocate = (bytes, reserve?: number, grow?: boolean) => {
            samePeak();
            const required = reserve ?? 0;
            optionalGrowth = grow === true;
            let accepted: boolean;
            try {
              accepted = optional(bytes, required, grow);
            } finally {
              optionalGrowth = false;
            }
            if (accepted) {
              const remaining = grant.held - grant.allocated;
              // Cleanup aid for the reserve-stealing mutant: no new dictionary array
              // exists yet. Refund this rejected charge before its assertion.
              if (remaining < required) budget.free(bytes);
              expect(
                remaining,
                "optional allocation consumed required future workspace",
              ).toBeGreaterThanOrEqual(required);
              reach.reach("required future workspace retained");
              if (grow === true && group) dictionaryPeak = group.peakWorkingBytes;
            }
            return accepted;
          };
          // Every growth of this grant reaches the governor here, required allocations'
          // private growth included. Required emit work stays inside the preflighted minimum;
          // only an optional dictionary growth may take free credit, and it never waits.
          const grow = governor.grow.bind(governor);
          governor.grow = (target, bytes) => {
            const grew = grow(target, bytes);
            if (target === grant && emitting) {
              expect(optionalGrowth, "emit grows only for optional dictionaries").toBe(true);
              if (grew) grown += bytes;
            }
            return grew;
          };
          const allocate = grant.allocate.bind(grant);
          grant.allocate = (bytes) => {
            samePeak();
            if (firstAllocation) {
              firstAllocation = false;
              expect(grant.held).toBeGreaterThanOrEqual(required);
              expect(grant.held - required).toBeLessThanOrEqual(1 << 20);
              if (mode !== "blocked")
                expect(
                  grant.held,
                  "plentiful dictionary headroom precedes buffers",
                ).toBeGreaterThan(required);
              reach.reach("preflight precedes every group buffer");
            }
            return allocate(bytes);
          };
          const close = () =>
            (closing ??= (async () => {
              emitting = false;
              await group?.abort();
              await writer.abort();
              if (retained) expect(retained.at(-1)).toBe(67);
              retained = undefined;
              if (shared) budget.free(shared);
              shared = 0;
              competitor?.free(competitor.allocated);
              competitor?.close();
              competitor = undefined;
              expect(grant.allocated).toBe(0);
              grant.close();
            })());
          onTestFinished(close);
          try {
            if (mode === "blocked") {
              const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
              competitor = await governor.admit({
                label: "retained reader",
                minimumBytes: free,
                spillable: false,
              });
              expect(competitor.allocate(free)).toBe(true);
              retained = new Uint8Array(free).fill(67);
              reach.reach("competing live allocation");
            }
            group = new GroupWriter({ ...options, writer, charge: budget });
            if (mode === "reclaimed") {
              const spare = grant.held - required;
              expect(spare).toBeGreaterThan(0);
              grant.release(spare);
              const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
              competitor = await governor.admit({
                label: "reader after preflight",
                minimumBytes: free,
                spillable: false,
              });
              expect(competitor.allocate(free)).toBe(true);
              retained = new Uint8Array(free).fill(67);
              reach.reach("unused optional prepayment reclaimed");
              reach.reach("competing live allocation");
            }
            if (mode === "shared") {
              shared = grant.held - required;
              expect(shared).toBeGreaterThan(0);
              expect(budget.allocate(shared)).toBe(true);
              reach.reach("surplus taken, governor free");
            }
            const prepaid = grant.held;
            emitting = true;
            await group.append([vectorOf(TEXT, values)], rows);
            const output = await group.finish();
            emitting = false;
            samePeak();
            expect(grant.held, "held grows only by observed optional growth").toBe(prepaid + grown);
            if (grown > 0) reach.reach("optional emit growth observed");
            if (shape === "paired") reach.reach("dictionary resized while emitting");
            expect(group.peakWorkingBytes).toBeLessThanOrEqual(required);
            reach.reach("no required emit growth or minimum increase");
            const chunk = output.columns[0];
            if (!chunk) throw new Error("Missing dictionary output");
            if (pressure) {
              expect(chunk.statistics.dictionarySize).toBeNull();
              reach.reach("bounded plain fallback");
            } else {
              expect(
                chunk.statistics.dictionarySize,
                "profitable repeated values retain dictionary pages",
              ).toBeGreaterThan(0);
              reach.reach("plentiful dictionary retained");
            }
            const actual = await readChunk(space, chunk);
            expect(actual.length).toBe(values.length);
            expect(actual.every((value, i) => sameValue(value, values[i] ?? null))).toBe(true);
            reach.reach("exact NULL and UTF8 rows");
          } finally {
            await close();
          }
          expect(governor.usedBytes).toBe(0);
          reach.reach("zero final charge");
        },
      ),
      {
        seed,
        numRuns: 14,
        examples: [
          [89, 8, 8, "plenty", "cycle"],
          [89, 8, 8, "blocked", "cycle"],
          [89, 8, 8, "reclaimed", "cycle"],
          [4096, 4, 32, "plenty", "cycle"],
          [4096, 4, 32, "blocked", "cycle"],
          [4096, 4, 32, "reclaimed", "cycle"],
          [89, 8, 8, "shared", "cycle"],
          [4096, 4, 32, "shared", "cycle"],
          // 32,768 entries resized up through the funded growth (review of #145, P2).
          [65536, 1, 8, "plenty", "paired"],
          [65536, 1, 8, "shared", "paired"],
        ],
        endOnFailure: true,
      },
    );
    reach.assertReached();
  });
