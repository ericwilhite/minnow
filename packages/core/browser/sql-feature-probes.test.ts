import { PGlite } from "@electric-sql/pglite";
import { describe, expect, it } from "vitest";
import rawProfile from "../postgres-feature-profile.json";
import rawMatrix from "../sql-feature-matrix.json";
import { featureBehaviorProbes } from "./sql-feature-probes.js";
import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";

it("pins omitted ON UPDATE as a product difference from PostgreSQL's NO ACTION", async () => {
  const pg = new PGlite(),
    minnow = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    const setup = [
      "CREATE TABLE p(name TEXT PRIMARY KEY)",
      "CREATE TABLE c(id INTEGER PRIMARY KEY,parent TEXT REFERENCES p(name))",
      "INSERT INTO p VALUES('old')",
      "INSERT INTO c VALUES(1,'old')",
    ];
    for (const sql of setup) {
      await pg.exec(sql);
      await minnow.execute(sql);
    }
    const rekey = "UPDATE p SET name='new' WHERE name='old'";
    await expect(pg.exec(rekey)).rejects.toMatchObject({ code: "23503" });
    await minnow.execute(rekey);
    expect((await minnow.query("SELECT parent FROM c")).rows()).toEqual([{ parent: "new" }]);
    expect((await pg.query("SELECT parent FROM c")).rows).toEqual([{ parent: "old" }]);
  } finally {
    await minnow.close();
    await pg.close();
  }
});

const expectedFeatureIds = [
  "aggregate.any-value",
  "mutation.insert-default-values",
  "mutation.insert-runtime-values",
  "mutation.upsert-replace",
  "mutation.update-keyless",
  "trigger.create-after",
  "trigger.create-before",
  "trigger.body-update-delete",
  "trigger.drop",
  "ddl.create-table-default",
  "ddl.generated-column",
  "ddl.unique-secondary-index",
  "ddl.check-constraint",
  "ddl.foreign-key",
  "ddl.create-view",
  "ddl.sequence",
  "ddl.serial",
  "ddl.identity",
  "ddl.alter-table-add-column-default",
  "transaction.begin",
  "transaction.end",
  "transaction.abort",
  "transaction.commit",
  "transaction.rollback",
  "transaction.savepoint",
  "transaction.session-settings",
  "transaction.show-setting",
  "transaction.ddl-inside",
  "parameter.positional",
  "predicate.match",
  "predicate.match-star",
  "predicate.match-parameter",
  "function.bm25",
  "subquery.correlated-json-aggregate",
  "expression.date-plus-integer",
  "function.string-extended",
  "json.query",
  "json.object",
  "json.arrow",
  "type.exact-numeric",
  "type.json-jsonb",
  "aggregate.json",
  "type.date",
  "function.to-date-timestamp",
  "function.make-date",
  "ddl.create-table",
  "ddl.type-spellings",
  "ddl.temporary-table",
  "ddl.named-column-constraint",
  "ddl.create-table-if-not-exists",
  "ddl.create-table-key-clause",
  "ddl.alter-table-add-column",
  "ddl.create-table-as-select",
  "ddl.enum",
  "ddl.secondary-index",
  "ddl.drop-secondary-index",
  "ddl.composite-secondary-index",
  "ddl.multiple-unique-constraints",
  "ddl.composite-primary-key",
  "ddl.composite-foreign-key",
  "ddl.alter-table-drop-column",
  "ddl.alter-table-rename-column",
  "ddl.add-column-if-not-exists",
  "ddl.drop-table",
  "ddl.drop-view",
  "ddl.foreign-key-on-update",
  "ddl.foreign-key-not-enforced",
  "ddl.foreign-key-set-default",
  "ddl.alter-column",
  "ddl.serial-non-key",
  "ddl.foreign-key-on-update-restrict",
] as const;

describe("browser SQL feature behavior probes", () => {
  it("keeps the independently authored feature and step populations fixed", () => {
    expect(featureBehaviorProbes.map(({ featureId }) => featureId)).toEqual(expectedFeatureIds);
    expect(new Set(expectedFeatureIds).size).toBe(expectedFeatureIds.length);
    expect(featureBehaviorProbes.reduce((total, probe) => total + probe.steps.length, 0)).toBe(166);
    expect(
      featureBehaviorProbes
        .flatMap(({ steps }) => steps)
        .filter((step) => step.kind === "query" && step.compareWithPglite === true),
    ).toHaveLength(2);
    expect(
      featureBehaviorProbes.flatMap(({ featureId, steps }) =>
        steps.flatMap((step) =>
          step.kind === "query" && step.throughExecute === true
            ? [[featureId, step.sql] as const]
            : [],
        ),
      ),
    ).toEqual([
      ["ddl.sequence", "SELECT NEXTVAL('order_ids') AS id"],
      ["ddl.sequence", "SELECT NEXTVAL('order_ids') AS id"],
      ["transaction.session-settings", "SHOW search_path"],
      ["transaction.show-setting", "SHOW server_version"],
    ]);
  });

  it("names supported matrix entries and covers every trigger and transaction example", () => {
    const supportedIds = new Set(
      rawMatrix.features.filter(({ status }) => status === "supported").map(({ id }) => id),
    );
    expect(featureBehaviorProbes.filter(({ featureId }) => !supportedIds.has(featureId))).toEqual(
      [],
    );

    for (const prefix of ["trigger.", "transaction."]) {
      expect(
        featureBehaviorProbes
          .map(({ featureId }) => featureId)
          .filter((featureId) => featureId.startsWith(prefix))
          .sort(),
      ).toEqual(
        rawMatrix.features
          .filter(({ id, status }) => status === "supported" && id.startsWith(prefix))
          .map(({ id }) => id)
          .sort(),
      );
    }

    expect(
      featureBehaviorProbes
        .map(({ featureId }) => featureId)
        .filter((featureId) => featureId.startsWith("ddl."))
        .sort(),
    ).toEqual(
      rawMatrix.features
        .filter(({ id, status }) => status === "supported" && id.startsWith("ddl."))
        .map(({ id }) => id)
        .sort(),
    );

    const classifications = new Map(
      rawProfile.overrides.map(({ classification, id }) => [id, classification]),
    );
    expect(
      featureBehaviorProbes
        .map(({ featureId }) => featureId)
        .filter((featureId) => !featureId.startsWith("ddl."))
        .filter((featureId) =>
          rawMatrix.features.some(
            ({ id, status }) =>
              id === featureId &&
              status === "supported" &&
              !id.startsWith("mutation.") &&
              !id.startsWith("trigger.") &&
              !id.startsWith("transaction.") &&
              (classifications.get(id) ?? rawProfile.defaults.supported) !== "compatible",
          ),
        )
        .sort(),
    ).toEqual(
      rawMatrix.features
        .filter(
          ({ id, status }) =>
            status === "supported" &&
            !id.startsWith("mutation.") &&
            !id.startsWith("ddl.") &&
            !id.startsWith("trigger.") &&
            !id.startsWith("transaction.") &&
            (classifications.get(id) ?? rawProfile.defaults.supported) !== "compatible",
        )
        .map(({ id }) => id)
        .sort(),
    );

    expect(
      rawProfile.overrides
        .filter(({ verification }) => verification === "acceptance")
        .map(({ id }) => id)
        .filter((id) => !featureBehaviorProbes.some(({ featureId }) => featureId === id)),
    ).toEqual([]);
  });

  it("leaves no supported acceptance category without an independent semantic oracle", () => {
    const probes = new Set(featureBehaviorProbes.map(({ featureId }) => featureId));
    const overrides = new Map(rawProfile.overrides.map((entry) => [entry.id, entry]));
    const missing = rawMatrix.features
      .filter(({ status }) => status === "supported")
      .filter(({ id }) => {
        const override = overrides.get(id);
        const featureClass = override?.classification ?? rawProfile.defaults.supported;
        if (id.startsWith("mutation.")) return featureClass !== "compatible" && !probes.has(id);
        const write =
          id.startsWith("ddl.") || id.startsWith("trigger.") || id.startsWith("transaction.");
        if (write) return !probes.has(id);
        const externallyCompared =
          featureClass === "compatible" && override?.verification !== "acceptance";
        return !externallyCompared && !probes.has(id);
      })
      .map(({ id }) => id);
    expect(missing).toEqual([]);
  });

  it("ensures every behavior probe is actually executed by sql-differential-run", () => {
    const overrides = new Map(rawProfile.overrides.map((entry) => [entry.id, entry]));
    const supported = new Set(
      rawMatrix.features.filter(({ status }) => status === "supported").map(({ id }) => id),
    );
    const dead = featureBehaviorProbes
      .filter((probe) => {
        const id = probe.featureId;
        if (!supported.has(id)) return true;
        const override = overrides.get(id);
        const featureClass = override?.classification ?? rawProfile.defaults.supported;
        if (id.startsWith("mutation.")) {
          if (featureClass !== "compatible") return false;
          return probe.replacesCompatibleMutationState !== true;
        }
        const write =
          id.startsWith("ddl.") || id.startsWith("trigger.") || id.startsWith("transaction.");
        if (write) return false;
        return featureClass === "compatible" && override?.verification !== "acceptance";
      })
      .map(({ featureId }) => featureId);
    expect(dead).toEqual([]);
  });

  it("uses the real target tables for every formerly count-only mutation", () => {
    const mutationQueries = new Map(
      featureBehaviorProbes
        .filter(({ featureId }) => featureId.startsWith("mutation."))
        .map(({ featureId, steps }) => [
          featureId,
          steps
            .filter(({ kind }) => kind === "query" || kind === "query-pattern")
            .map(({ sql }) => sql),
        ]),
    );
    expect(mutationQueries).toEqual(
      new Map([
        ["mutation.insert-default-values", ["SELECT name, score FROM defaulted_insert"]],
        [
          "mutation.insert-runtime-values",
          [
            "SELECT id, noted_at, sample, token FROM runtime_values",
            "SELECT id, noted_at IS NOT NULL AS has_time, sample >= 0 AND sample < 1 AS sample_in_range, token IS NOT NULL AS has_token FROM runtime_values",
          ],
        ],
        [
          "mutation.upsert-replace",
          ["SELECT name, score, bonus FROM keyed ORDER BY name NULLS LAST"],
        ],
        ["mutation.update-keyless", ["SELECT region, amount FROM rows ORDER BY region NULLS LAST"]],
      ]),
    );
    expect(
      featureBehaviorProbes
        .filter(({ replacesCompatibleMutationState }) => replacesCompatibleMutationState === true)
        .map(({ featureId }) => featureId),
    ).toEqual([
      "mutation.insert-default-values",
      "mutation.insert-runtime-values",
      "mutation.update-keyless",
    ]);
  });

  it("makes every result shape and expected error explicit", () => {
    for (const probe of featureBehaviorProbes) {
      expect(probe.steps.length, probe.featureId).toBeGreaterThan(0);
      for (const step of probe.steps) {
        expect(step.sql.trim(), probe.featureId).not.toBe("");
        if (
          step.kind === "query" ||
          step.kind === "query-pattern" ||
          (step.kind === "mutation" && step.expected !== undefined)
        ) {
          const expected = step.expected;
          if (expected !== undefined) {
            for (const row of expected.rows) {
              expect(row, `${probe.featureId}: ${step.sql}`).toHaveLength(expected.columns.length);
            }
          }
        }
        if (step.kind === "mutation") expect(step.affectedRows).toBeGreaterThanOrEqual(0);
        if (step.kind === "error") {
          expect(step.errorName.trim()).not.toBe("");
          expect(step.includes.trim()).not.toBe("");
        }
      }
    }
  });

  it("requires the source error class and target-specific message for negative probes", () => {
    expect(
      featureBehaviorProbes.flatMap(({ featureId, steps }) =>
        steps.flatMap((step) =>
          step.kind === "error" ? [[featureId, step.errorName, step.includes] as const] : [],
        ),
      ),
    ).toEqual([
      ["ddl.unique-secondary-index", "UniqueViolationError", "Duplicate key in unique index"],
      ["ddl.check-constraint", "CheckViolationError", "Check constraint"],
      ["ddl.foreign-key", "ForeignKeyViolationError", "Foreign key"],
      ["ddl.named-column-constraint", "CheckViolationError", "Check constraint"],
      ["ddl.create-table-key-clause", "UniqueViolationError", "Duplicate key in unique index"],
      ["ddl.enum", "PlanningError", 'invalid input value for enum mood: "unknown"'],
      ["ddl.secondary-index", "PlanningError", 'relation "keyed_score_idx" already exists'],
      ["ddl.drop-secondary-index", "PlanningError", 'relation "keyed_score_idx" already exists'],
      [
        "ddl.composite-secondary-index",
        "PlanningError",
        'relation "keyed_score_bonus_idx" already exists',
      ],
      ["ddl.multiple-unique-constraints", "UniqueViolationError", "Duplicate key in unique index"],
      ["ddl.composite-primary-key", "UniqueViolationError", "Duplicate key in unique index"],
      ["ddl.composite-foreign-key", "ForeignKeyViolationError", "Foreign key"],
      ["ddl.alter-table-rename-column", "PlanningError", 'column "old_name" does not exist'],
      [
        "ddl.foreign-key-on-update-restrict",
        "RestrictViolationError",
        "restricts the parent change",
      ],
    ]);
  });
});

it("matches PostgreSQL 0A000 refusal for fractional numeric RANGE offset over integer keys", async () => {
  const sql =
    "SELECT k, COUNT(*) OVER (ORDER BY k RANGE 1.5 PRECEDING) AS n FROM (SELECT 0 AS k UNION ALL SELECT 1 AS k UNION ALL SELECT 2 AS k) AS frame_keys ORDER BY k";
  const pg = await PGlite.create();
  const minnow = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await expect(pg.query(sql)).rejects.toMatchObject({ code: "0A000" });
    await expect(minnow.query(sql)).rejects.toMatchObject({ sqlState: "0A000" });
  } finally {
    await minnow.close();
    await pg.close();
  }
});
