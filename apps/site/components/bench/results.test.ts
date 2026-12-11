import { expect, it } from "vitest";
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import type {
  DatasetRecord,
  FeatureSuiteResult,
  LiveSuiteResult,
  ReferenceSuiteResult,
  WriteSuiteResult,
} from "@/bench/protocol";
import { DEFAULT_COLUMNS, ENGINES, columnsFor } from "./config";
import { FeatureResults, LiveResults, ReadResults, StorageResults, WriteResults } from "./results";

it("does not upgrade a legacy saved pass into a claim of complete read coverage", () => {
  const result: ReferenceSuiteResult = {
    datasetId: "legacy",
    scale: 1,
    secondaryIndexes: "none",
    sampleCount: 5,
    engines: ["minnow"],
    queries: [],
    totalMsByEngine: {},
    supportedByEngine: {},
    coverageByEngine: {},
    passed: true,
  };
  // Older saved JSON contains passed:true without the new coverage evidence.
  Reflect.deleteProperty(result, "coverageByEngine");
  const html = renderToStaticMarkup(createElement(ReadResults, { result, columns: [] }));
  expect(html).not.toContain("Every expected query");
  expect(html).toContain("unavailable in this saved run");
  expect(html).toContain("predates workload coverage counts");
});

it("does not upgrade a legacy saved pass into a claim of complete live coverage", () => {
  const result: LiveSuiteResult = {
    datasetId: "legacy",
    scale: 1,
    sampleCount: 7,
    engines: ["minnow"],
    cases: [],
    supportedByEngine: {},
    coverageByEngine: {},
    passed: true,
  };
  Reflect.deleteProperty(result, "coverageByEngine");
  const html = renderToStaticMarkup(createElement(LiveResults, { result, columns: [] }));
  expect(html).not.toContain("Every affected subscription");
  expect(html).toContain("unavailable in this saved run");
});

it("keeps DuckDB-Wasm opt-in and renders its exact version and download size in result tables", () => {
  expect(DEFAULT_COLUMNS).not.toContain("duckdb");
  const duckdb = ENGINES.find((choice) => choice.id === "duckdb");
  expect(duckdb).toMatchObject({
    id: "duckdb",
    engine: "duckdb",
    label: "DuckDB-Wasm",
    version: "v1.32.0",
    download: "7.6 MiB",
  });

  const cols = columnsFor(["minnow", "duckdb"]);
  const readHtml = renderToStaticMarkup(
    createElement(ReadResults, {
      columns: cols,
      result: {
        datasetId: "d1",
        scale: 1,
        secondaryIndexes: "none",
        sampleCount: 7,
        engines: ["minnow", "duckdb"],
        queries: [
          {
            id: "q1",
            name: "Order point lookup",
            complexity: "simple",
            workload: "oltp",
            sql: "SELECT 1",
            tables: ["orders"],
            expectedRows: 1,
            oracleRows: 1,
            engines: [
              {
                engine: "minnow",
                supported: true,
                prepareMs: 0.1,
                medianMs: 0.2,
                p95Ms: 0.3,
                resultRows: 1,
                checksum: 1,
                verified: true,
              },
              {
                engine: "duckdb",
                supported: true,
                prepareMs: 0.4,
                medianMs: 1.2,
                p95Ms: 1.5,
                resultRows: 1,
                checksum: 1,
                verified: true,
              },
            ],
          },
        ],
        totalMsByEngine: { minnow: 0.2, duckdb: 1.2 },
        supportedByEngine: { minnow: 1, duckdb: 1 },
        coverageByEngine: {
          minnow: { expected: 1, attempted: 1, supported: 1, verified: 1, failed: 0 },
          duckdb: { expected: 1, attempted: 1, supported: 1, verified: 1, failed: 0 },
        },
        passed: true,
      },
    }),
  );
  expect(readHtml).toContain("DuckDB-Wasm");
  expect(readHtml).toContain("v1.32.0 · 7.6 MiB");

  const writeHtml = renderToStaticMarkup(
    createElement(WriteResults, {
      columns: cols,
      result: {
        datasetId: "d1",
        scale: 1,
        sampleCount: 5,
        engines: ["duckdb"],
        tableColumns: ["key_id"],
        cases: [
          {
            id: "insert-1",
            name: "Insert 1 row",
            operation: "insert",
            workload: "oltp",
            rows: 1,
            seedRows: 0,
            expectedTableRows: 1,
            oracleChecksum: 1,
            checksumAgreement: null,
            engines: [
              {
                engine: "duckdb",
                supported: true,
                medianMs: 2.5,
                p95Ms: 3.1,
                rowsPerSecond: 400,
                tableRows: 1,
                checksum: 1,
                verified: true,
              },
            ],
          },
        ],
        totalMsByEngine: { duckdb: 2.5 },
        supportedByEngine: { duckdb: 1 },
        coverageByEngine: {
          duckdb: { expected: 1, attempted: 1, supported: 1, verified: 1, failed: 0 },
        },
        passed: true,
      } satisfies WriteSuiteResult,
    }),
  );
  expect(writeHtml).toContain("v1.32.0 · 7.6 MiB");

  const featureHtml = renderToStaticMarkup(
    createElement(FeatureResults, {
      result: {
        matrixVersion: 1,
        supportedCount: 1,
        unsupportedCount: 0,
        engines: ["duckdb"],
        driftFailures: 0,
        features: [
          {
            id: "select.basic",
            status: "supported",
            example: "SELECT 1",
            engines: [{ engine: "duckdb", outcome: "accepts", accepted: true, ms: 0.5 }],
          },
        ],
      } satisfies FeatureSuiteResult,
    }),
  );
  expect(featureHtml).toContain("DuckDB-Wasm");
  expect(featureHtml).toContain("v1.32.0 · 7.6 MiB");
});

it("renders failed OPFS persistence errors honestly in StorageResults", () => {
  const record: DatasetRecord = {
    id: "d2",
    createdAt: new Date(0).toISOString(),
    scale: 1,
    totalRows: 1000,
    tableRows: { orders: 1000 },
    compression: "gzip",
    targetBlockBytes: 1_048_576,
    durability: "relaxed",
    secondaryIndexes: "none",
    engines: {
      duckdb: {
        engine: "duckdb",
        status: "failed",
        storageName: "",
        version: "unavailable",
        persistence: "not materialized",
        dataStoredBytes: null,
        indexStoredBytes: null,
        storedBytes: null,
        buildMs: 0,
        insertMs: 0,
        indexMs: 0,
        error: "OPFS unavailable (in-memory fallback is disabled)",
      },
    },
  };
  const html = renderToStaticMarkup(createElement(StorageResults, { record }));
  expect(html).toContain("DuckDB-Wasm unavailable");
  expect(html).toContain("OPFS unavailable (in-memory fallback is disabled)");
});
