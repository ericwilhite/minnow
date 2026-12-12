import { describe, expect, it } from "vitest";
import { ENGINES, measure, type EngineSpec } from "./library-sizes.mjs";

function engine(id: string): EngineSpec {
  const spec = ENGINES.find((candidate) => candidate.id === id);
  if (spec === undefined) throw new Error(`Missing size comparison engine: ${id}`);
  return spec;
}

describe("compressed download budgets", () => {
  it("keeps the engine with its larger durable adapter below SQLite's loader and Wasm", async () => {
    const [minnow, sqlite] = await Promise.all([
      measure(engine("minnow")),
      measure(engine("sqlite")),
    ]);

    expect(sqlite.assets.map((asset) => asset.name)).toContain("sqlite3.wasm");
    expect(minnow.totalGzipBytes, "engine plus OPFS gzip bytes").toBeLessThan(
      sqlite.totalGzipBytes,
    );
  });

  it("bounds the generic worker with every store and its separate client", async () => {
    const base = engine("minnow");
    const [worker, client] = await Promise.all([
      measure({ ...base, entrySource: 'import "@minnowdb/core/worker";' }),
      measure({ ...base, entrySource: 'export * from "@minnowdb/core/client";' }),
    ]);

    // The client and worker run in separate realms. Count both downloads without sharing code;
    // disabling splitting also counts all dynamically imported adapters in the worker bundle.
    // A tight absolute budget, not a claim that this two-download setup is below SQLite: the
    // frame-parser measurement plus a little headroom (570,953 bytes). Against main f452eb82's
    // 569,970 bytes, the worker grows 983 gzip bytes and the client is byte-identical.
    // library-size-audit.mts attributes all 3,353 added raw bytes to shared engine/query.js
    // (+3,149), frame-offsets.js (+158) and query-identity.js (+46); no next/ or test input.
    // These implement signed/rounded frame parsing, bound validation and exact literal
    // identity, alongside typed compilation in the same R19 parser. Explicitly rebaseline
    // main's 556.75 KiB cap to 558 KiB: the old cap fails by 841 bytes; 439 bytes remain.
    // Native interval/series provenance: worker plus client is 571,449 gzip bytes.
    // Raise this combined cap once by 256 bytes; standalone client isolation is unchanged.
    // Native JSON call provenance: 571,749 combined gzip bytes (+208 over d0562725).
    // Raise this cap once by 256 bytes; private rebuild/test inputs stay unreachable.
    // Aggregate/record provenance: 572,077 combined gzip bytes (+328); client unchanged.
    // Raise once by 256 bytes; native/test inputs remain excluded.
    // Reviewed record identity: 572,499 combined gzip bytes (+422); client unchanged.
    // Raise once by 512; shared parser/optimizer only, with no next/ or test inputs.
    // Catalog/type/identifier/CTE provenance: 573,238 combined gzip bytes.
    // Raise once by 768 over main; audit against b091f51d confirms the client is unchanged
    // and only shared parser/provenance modules grow. No next/ or test input ships.
    // Exact native FK provenance / schema-action comparison: 573,644 combined gzip bytes.
    // Raise once by 256; client stays byte-identical and private rebuild inputs stay excluded.
    // Native display-label provenance: 573,743 combined gzip bytes (+75 versus a249070e).
    // The client is byte-identical; only shared engine/query.js grows (186 raw bytes).
    // Raise once by 256 bytes; the audit finds no native/test input or new module.
    // Copy-meter hooks and linear typing: 574,475 combined gzip bytes.
    // Raise once by 768 bytes; client/private-input isolation budgets stay unchanged.
    // #109 one seam for engine-made names (engine/minted-names.js, which keeps 0.x's spellings in
    // one table; query.js and optimizer.js route through it): 575,478 combined gzip bytes (+760
    // over main 574,718, which had 2 bytes left). Raise once by 1 KiB; the client is
    // byte-identical and the private-input isolation stays unchanged.
    // #110 escape strings read as PostgreSQL does under next/ (engine/escape-strings.js and the
    // tokenizer branches in query.js): 577,368 combined gzip bytes (+1,722 over main 20db82c5).
    // Raise once by 1.75 KiB; the client is byte-identical and the private-input isolation stays.
    // #156 PostgreSQL NUMERIC modifiers and REAL rounding: 580,371 combined gzip bytes (+2,835
    // over the 564 KiB cap). library-size-audit.mts against e2203efb attributes the worker's
    // +7,821 raw / +2,870 gzip bytes to engine/query.js (+6,233), the new numeric-input.js (+867),
    // catalog-ddl-sources.js (+509), optimizer.js (+187), migration-backfill.js (+41) and
    // schema.js (+34). Raise once by 3 KiB; the client is byte-identical and no next/ or test
    // input ships.
    // DEV-1168 private-mode auto-store fallback and choice-store repair (engine/auto-store.js,
    // storage/opfs/store.js): 580,919 combined gzip bytes (+548 over #156; 311 bytes over cap).
    // Raise once by 512 bytes; the client is byte-identical and no next/ or test input ships.
    // #221 1.0 Schema DSL parity (smallint, bigint, real, bytea, aliases, declarative secondary
    // indexes in engine/schema.js + engine/schema-wire.js, with 1.0 planner hooks split into
    // next/lower/native-migration-hooks.ts so engine+OPFS stays below SQLite Wasm): 583,025
    // combined gzip bytes. Raise once by 2 KiB; no next/ or test input ships in 0.x bundles.
    // #222 MERGE/TRUNCATE/CTAS/DDL parser extensions (engine/query.js +1,948 raw,
    // engine/catalog-ddl-sources.js +140 raw): +500 gzip over main; client is byte-identical.
    expect(
      worker.totalGzipBytes + client.totalGzipBytes,
      "worker plus client gzip bytes",
    ).toBeLessThanOrEqual(570 * 1024);
  });
});
