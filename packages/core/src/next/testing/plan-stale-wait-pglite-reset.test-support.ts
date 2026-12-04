import type { PGlite } from "@electric-sql/pglite";
import { expect } from "vitest";
import {
  AUDIT,
  BASE,
  BUMP,
  CHANGES,
  type History,
  PAD,
  POSTGRES_TRIGGER,
  ROWS,
  SPARE,
  T2,
} from "./plan-stale-wait.test-support.js";

/** Built-in objects have OIDs below 16384. Include every namespace, including temporary ones. */
async function catalog(pg: PGlite): Promise<string[]> {
  const { rows } = await pg.query<{ object: string }>(`
    SELECT 'relation ' || oid::regclass::text AS object FROM pg_class WHERE oid >= 16384
    UNION ALL SELECT 'type ' || oid::regtype::text FROM pg_type WHERE oid >= 16384
    UNION ALL SELECT 'function ' || oid::regprocedure::text FROM pg_proc WHERE oid >= 16384
    UNION ALL SELECT 'schema ' || nspname FROM pg_namespace
    UNION ALL SELECT 'prepared ' || name FROM pg_prepared_statements
    ORDER BY 1
  `);
  return rows.map(({ object }) => object);
}

/** Reset a history on this connection, checking it against this instance's fresh catalog. */
export async function planStaleReset(pg: PGlite) {
  await pg.waitReady;
  const freshCatalog = await catalog(pg);
  return async (h: History) => {
    // A history that failed part way (while shrinking) may have left a transaction open.
    await pg.exec("ROLLBACK");
    // Dropping relations alone leaves their standalone trigger functions behind (e.g. touch_t()).
    await pg.exec("DEALLOCATE ALL; DROP SCHEMA IF EXISTS plan_stale_wait CASCADE");
    expect(await catalog(pg), "PGlite catalog after reset").toEqual(freshCatalog);
    const change = CHANGES[h.change];
    if (change === undefined) throw new Error(h.change);
    await pg.exec(
      `CREATE SCHEMA plan_stale_wait; SET search_path = plan_stale_wait; ${BUMP}; ${BASE}; ${ROWS}; ${T2}; ${SPARE}; ${PAD}; ${AUDIT}`,
    );
    await pg.exec("INSERT INTO audit VALUES (1, 0)");
    for (const sql of change.postgresSetup ?? change.setup ?? []) await pg.exec(sql);
    if (change.trigger === true) await pg.exec(POSTGRES_TRIGGER);
    return change;
  };
}
