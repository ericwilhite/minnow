# Lowering inventory (track B6, Phase 1)

What each construct of the existing front end becomes in the IR (`ir/ir.ts`), what is refused at
first, what the front end must change, and what lowering needs from other contracts.

Sources: `plan/model.ts` (`CompiledQuery`, `Expression`), `engine/query.ts` (`CompiledStatement`,
parser, shape passes), `engine/optimizer.ts` (rewrites, decorrelator), `engine/database.ts`
(`#applyCatalogRewrites`, statement execution), `engine/sql-semantics.ts`, `engine/sql-domains.ts`.

Status:

- **M1** — lowered now (Phase 2 increment 1), covered by `lowerer.test.ts`, the differential
  test against the current engine (`testing/lowering-differential.test.ts`) and the PostgreSQL
  oracle (`testing/lowering-pglite.test.ts`, one case per finding of review B6-p2a); every plan
  those run is type-checked (`testing/ir-check.ts`).
- **M3** — lowered now (Phase 2 increment 2), covered by `from.test.ts` (join order, build
  sides, access paths), the differential test, the PostgreSQL oracle
  (`testing/lowering-pglite-m3.test.ts`) and the plan type checker.
- **L** — lowered in a later increment as described; refused until then with
  `UnsupportedPlanError` (stage "lower") and the construct key in parentheses.
- **U** — refused at first with `UnsupportedPlanError(construct)` (`lower/errors.ts`).
- **R** — needs a contract change first (see "Contract requests"); refused with the key shown
  until it lands.

## Query blocks (`CompiledQuery`)

| Front-end construct                                                    | IR                                                                                                                                                                                                                                                                                               | Status                                      |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------- |
| `base` / join source naming a table                                    | `scan` (columns pruned to those referenced; `emitLocator` + `fetch` for late materialization when the cost model picks it)                                                                                                                                                                       | M1                                          |
| equality on every primary-key or unique-index column                   | `keyLookup` (keys cast to the index column types; see "Keys")                                                                                                                                                                                                                                    | M1                                          |
| range on a leading ordered-index column                                | `indexRange`: equality on a prefix plus one range on the next column, under byte-order collation; chosen when the estimated fraction read is at most 5% (`INDEX_RANGE_MAX_FRACTION`), else a scan with a filter                                                                                  | M3                                          |
| `derived` (derived table, inlined CTE, view body)                      | the subtree, its output renamed                                                                                                                                                                                                                                                                  | M1                                          |
| `union` (`UNION`/`INTERSECT`/`EXCEPT` [`ALL`])                         | `setOp` (left-associative chain as the front end orders it)                                                                                                                                                                                                                                      | M3                                          |
| `recursive` (WITH RECURSIVE)                                           | `recursive` + `workTableScan`                                                                                                                                                                                                                                                                    | M3                                          |
| `recursive.series` (GENERATE_SERIES)                                   | `series` (original argument arity and typed start/stop/step)                                                                                                                                                                                                                                     | M3                                          |
| `windowed` source + `WindowSpec`s                                      | `window`, one per distinct PARTITION BY / ORDER BY (partition, order and argument expressions are columns of the inner block); frame offsets are expressions without columns                                                                                                                     | M3                                          |
| `joins[]` kind `inner`                                                 | `join` `inner`, `hash` on `left`/`right` keys, rest of `on` as `residual`; order chosen by the cost model                                                                                                                                                                                        | M3                                          |
| `crossJoinPlan` (comma join, CROSS JOIN)                               | `join` `cross` (or `inner` once WHERE supplies keys)                                                                                                                                                                                                                                             | M3                                          |
| `joins[]` kind `left`                                                  | `join` `left` (probe = preserved side)                                                                                                                                                                                                                                                           | M3                                          |
| RIGHT JOIN                                                             | already a mirrored `left` (front end)                                                                                                                                                                                                                                                            | M3                                          |
| `full: true`, or its UNION ALL desugar                                 | `join` `full`, or the `setOp` the front end built — never re-fused                                                                                                                                                                                                                               | M3                                          |
| `joins[]` kind `semi` / `anti` (decorrelated IN/EXISTS)                | `join` `semi` / `anti`                                                                                                                                                                                                                                                                           | M3                                          |
| decorrelated nullable `IN` needing three-valued marks                  | `join` `mark` (output: left columns + one bool); the subquery's WHERE, correlated conditions included, goes in `join.filter`, only the comparison in `residual` (R20.5). The decorrelator rewrites correlated `IN` into joins first, so in practice only uncorrelated `IN` / `NOT IN` reaches it | M3                                          |
| `natural` / `using`                                                    | already expanded (`expandNaturalJoins`, `mergeJoinColumns`)                                                                                                                                                                                                                                      | M3                                          |
| `inputHints` on a LEFT join                                            | not used: the hint only narrows what the joined side reads, so that side is read with its own conditions alone                                                                                                                                                                                   | M3 (ignored)                                |
| `lateral` left correlated after `decorrelateLateralSources`            | relation-valued `apply`                                                                                                                                                                                                                                                                          | U (`lateral`)                               |
| `predicates` (WHERE conjuncts)                                         | pushed into `scan.filter` where they read one scan, else `filter`; join keys become `join` keys                                                                                                                                                                                                  | M1                                          |
| `groupBy` + aggregates                                                 | `project` (keys and arguments), `aggregate`                                                                                                                                                                                                                                                      | M1                                          |
| `pendingSelectShape.groupingSets` / ROLLUP / CUBE                      | the front end's UNION ALL of grouped blocks with GROUPING literals → `setOp`                                                                                                                                                                                                                     | M3                                          |
| SELECT DISTINCT                                                        | already a `groupBy` over the selected expressions → `aggregate` with no aggregates                                                                                                                                                                                                               | M1                                          |
| DISTINCT ON                                                            | the front end's window + filter → `window`, `filter`                                                                                                                                                                                                                                             | M3                                          |
| `having`                                                               | `filter` over the aggregate                                                                                                                                                                                                                                                                      | M1                                          |
| `orderBy`                                                              | `sort` (keys projected first; `MINNOW_COLLATE` → `SortKey.collation`)                                                                                                                                                                                                                            | M1                                          |
| `limit` / `offset` (constants or `limitParameter` / `offsetParameter`) | `sort.limit` (top-N) or `limit`, `Bound` const or param                                                                                                                                                                                                                                          | M1                                          |
| `limitWithTies`                                                        | `sort.withTies`                                                                                                                                                                                                                                                                                  | M1                                          |
| `usesStatementDatetime`                                                | `PhysicalPlan.clockSlot`                                                                                                                                                                                                                                                                         | M1                                          |
| `usesVolatileFunctions`, `usesSequenceCalls`                           | `PhysicalPlan.volatile`; every `apply` over them `memoize: false`                                                                                                                                                                                                                                | M1                                          |
| FROM-less SELECT (`noFrom` source)                                     | `values` with one empty row                                                                                                                                                                                                                                                                      | M1                                          |
| JSON_TABLE (constant document)                                         | already rows at parse time → `values`                                                                                                                                                                                                                                                            | M1                                          |
| `fts` (MATCH/BM25 AGAINST)                                             | MATCH → non-strict `fts_match`; BM25 → snapshot-corpus `fts` before WHERE, then score columns; single-base BM25/wildcard restrictions retained                                                                                                                                                   | L (scan route; durable accelerator pending) |

## Expressions (`Expression`)

| Front-end construct                                                                                             | IR                                                                                                                                                                                                                                                                     | Status                                                                                                                 |
| --------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `literal`                                                                                                       | `literal` (integer: int4, else int8, else numeric, by magnitude; `exactText`/`decimal` → numeric with its scale; `timestamp`/`zoned` → timestamp(tz); `sqlDomain` → that type; string → PostgreSQL's `unknown`, typed by context)                                      | M1                                                                                                                     |
| `parameter`                                                                                                     | `param` slot `index`; type from its position (or `parameterTypes`), `text` when nothing fixes it                                                                                                                                                                       | M1                                                                                                                     |
| `column`                                                                                                        | `column` by position                                                                                                                                                                                                                                                   | M1                                                                                                                     |
| `binary` (`+ - * / % ‖`)                                                                                        | `call` (`add`, `sub`, `mul`, `div`, `mod`, `concat`) resolved by operand types; `integer` flag ignored: integer `/` falls out of int types                                                                                                                             | M1                                                                                                                     |
| `call` scalar function                                                                                          | `call` with the PostgreSQL function name, overload resolved                                                                                                                                                                                                            | M1                                                                                                                     |
| `CAST`                                                                                                          | `cast` to the target type (`declaredTypeName` for numeric targets, C5)                                                                                                                                                                                                 | M1                                                                                                                     |
| `MINNOW_COLLATE`                                                                                                | the collation of the enclosing `compare` / `inList` / `SortKey`                                                                                                                                                                                                        | M1                                                                                                                     |
| `MINNOW_TIMESTAMP_TEXT`, `MINNOW_TO_CHAR_LOCAL`                                                                 | dropped: `timestamp(zoned: false)` already renders without a zone                                                                                                                                                                                                      | M1                                                                                                                     |
| `MINNOW_JSON_GET(_TEXT)`                                                                                        | `call` (`json_get`, `json_get_text`), typed JSON/JSONB extraction; source-bounded raw JSON and checkpointed JSONB project/filter execution                                                                                                                             | M1                                                                                                                     |
| `MINNOW_ARRAY_*`, `MINNOW_REGEX_MATCH`, `ARRAY`                                                                 | `call` (`array_at`…, `regex_match`)                                                                                                                                                                                                                                    | L                                                                                                                      |
| `MINNOW_TUPLE_KEY` (decorrelation)                                                                              | several `join` keys (one per tuple member, `nullSafe` per the decorrelator)                                                                                                                                                                                            | L                                                                                                                      |
| `CURRENT_DATE`, `CURRENT_TIMESTAMP`, `LOCALTIME`                                                                | casts of the clock `param`                                                                                                                                                                                                                                             | M1                                                                                                                     |
| `NEXTVAL`, `CURRVAL` (sequence name resolved from the catalog)                                                  | `call` `nextval` / `currval` with the sequence id                                                                                                                                                                                                                      | M1                                                                                                                     |
| `RANDOM`, `GEN_RANDOM_UUID`                                                                                     | `call`; sets `volatile`                                                                                                                                                                                                                                                | M1                                                                                                                     |
| aggregate `call` (COUNT, SUM, AVG, MIN, MAX, STRING_AGG, JSON_ARRAYAGG, percentiles, MODE, MINNOW_SINGLE_VALUE) | `AggregateCall` (`distinct`, `filter`, `orderBy`); SUM(int2/int4) → int64, SUM(int8) → decimal(null, 0), AVG(int/numeric) → numeric, AVG(float) → float64 (C11)                                                                                                        | M1 (scalar-fraction numeric ordered sets supported; JSON aggregates supported; interval interpolation: L, `aggregate`) |
| `window`                                                                                                        | `WindowCall` in a `window` operator (the front end already moved them into `windowed` sources)                                                                                                                                                                         | M3                                                                                                                     |
| `condition` comparisons, `IS [NOT] DISTINCT FROM`, `IS [NOT] NULL`, `IS TRUE`                                   | `compare`, `distinctFrom`, `isNull`; `IS TRUE` is `distinctFrom` (negated, literal true)                                                                                                                                                                               | M1                                                                                                                     |
| `condition` `IN` / `NOT IN` list                                                                                | `inList`                                                                                                                                                                                                                                                               | M1                                                                                                                     |
| `condition` `= ANY(array)` / `<> ALL(array)`                                                                    | `inList` for an `ARRAY[…]` of constants; `call` `any_array` / `all_array` (three-valued) for an array value                                                                                                                                                            | M3 for `ARRAY[…]`; L (`function`) for array values                                                                     |
| `condition` LIKE / ILIKE / SIMILAR TO                                                                           | `like` (`escape`)                                                                                                                                                                                                                                                      | M1                                                                                                                     |
| `logical`, `not`, `case`, `list`                                                                                | `and`/`or` (flattened), `not`, `case`, `inList` items                                                                                                                                                                                                                  | M1                                                                                                                     |
| uncorrelated `subquery` (scalar)                                                                                | `initPlans` slot + `param` (a `single_value` aggregate raises 21000 on a second row)                                                                                                                                                                                   | M3                                                                                                                     |
| uncorrelated `IN (subquery)` / `exists`                                                                         | `join` `semi` / `anti` / `mark`; an init plan where no join can attach (HAVING, grouped select lists, DML expressions)                                                                                                                                                 | M3                                                                                                                     |
| correlated `subquery` / `exists` / quantified, left by the decorrelator                                         | `apply` (`scalar` / `exists` / `quantified`), bindings into slots, `memoize` unless volatile. The decorrelator turns nearly all of them into joins first, and the front end refuses the shapes it cannot (see "Still needed" 4), so `apply` is rarely reached from SQL | M3                                                                                                                     |
| correlated subquery elsewhere (inside an aggregate argument, ORDER BY of a window)                              | none                                                                                                                                                                                                                                                                   | U (`correlatedSubquery`)                                                                                               |
| a function the kernels do not provide yet                                                                       | none                                                                                                                                                                                                                                                                   | U (`function`)                                                                                                         |

## Statements (`CompiledStatement`)

| Statement                                                     | Lowered to                                                                                                                                                                                                                                 | Status                                      |
| ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------- |
| `select`                                                      | `LoweredQuery`; `pointRead` when the only data access is `keyLookup`                                                                                                                                                                       | M1                                          |
| `insert` VALUES / DEFAULT VALUES                              | `values` (each `DEFAULT` and omitted column from `lowerTableRules().defaults`, `nextval` included) → `project` to catalog order, generated placeholders deferred to the admitted row-rule scope, casts to column types → `modify` `insert` | M1                                          |
| `insert` … SELECT                                             | the query subtree → same `project` → `modify` `insert`                                                                                                                                                                                     | M1                                          |
| `insert` ON CONFLICT DO NOTHING                               | `modify` `upsert`, action `nothing`, arbiters = the unique index whose columns equal the target (PostgreSQL's inference; none: 42P10), or every unique index for `anyTarget`                                                               | M1 (IR additions landed)                    |
| `insert` ON CONFLICT DO UPDATE (`replace`, `update`, `where`) | `modify` `upsert`, assignments over (existing row ++ EXCLUDED row), `onRepeat: "error"`; an unqualified name is ambiguous (42702); generated columns deferred until the materialized assignments enter the rule scope                      | M1 (IR additions landed)                    |
| `insert` RETURNING (`*`, names, `returningItems`)             | `modify.returning` over the written row                                                                                                                                                                                                    | M1                                          |
| `update` (assignments, predicates)                            | `scan` (target, `emitLocator`) → `filter` → `project` (locator, assigned values, generated placeholders) → `modify` `update`, `assigned` = assigned columns + those generated columns, `onRepeat: "error"`                                 | M1                                          |
| `update` SET col = DEFAULT                                    | the column's default expression                                                                                                                                                                                                            | M1                                          |
| `update` … FROM                                               | target ⋈ sources (inner, cost-ordered) → same → `onRepeat: "first"` (first match wins, as today)                                                                                                                                           | M3                                          |
| `update` / `delete` RETURNING reading FROM columns            | `modify.returning` over the table row ++ passthrough input columns (lowering builds it)                                                                                                                                                    | front end refuses it (see "Still needed")   |
| `delete` (predicates)                                         | `scan` (`emitLocator`) → `filter` → `project` (locator) → `modify` `delete`                                                                                                                                                                | M1                                          |
| TRUNCATE                                                      | `modify` `truncate` (command tag TRUNCATE); refused (0A000) when another table's foreign key references it                                                                                                                                 | M1                                          |
| `delete` … USING                                              | target ⋈ sources → `onRepeat: "first"`                                                                                                                                                                                                     | M3                                          |
| `merge`                                                       | `modify` `merge`: target LEFT JOIN source (source table, view or query), actions in order, each reading (source ++ locator ++ target row)                                                                                                  | M3                                          |
| `create-table`                                                | `CatalogChange` `createTable`: types via `declaredColumnType` (lower/columns.ts), defaults/CHECK/generated as normalized SQL text, PK/UNIQUE/FK by column position                                                                         | M1 (SERIAL, self-references: R, access 1–2) |
| `create-table-as`                                             | `createTable` (types of the lowered query) + `followUp` INSERT … SELECT; WITH NO DATA has no follow-up                                                                                                                                     | M1                                          |
| `add-column`, `rename-column`, `drop-column`                  | `alterTable` with the table's next definition                                                                                                                                                                                              | M1                                          |
| `create-index`, `drop-index`                                  | `createIndex` (role `secondary`, with the `unique` flag for CREATE UNIQUE INDEX) / `dropIndex` (looked up by name; a PRIMARY KEY or UNIQUE constraint's own index is refused, 2BP01)                                                       | M1                                          |
| `drop-table`                                                  | `dropTable`                                                                                                                                                                                                                                | M1                                          |
| `create-sequence`                                             | `createSequence` (start 1, increment 1, int8 bounds, no cycle: what the front end parses)                                                                                                                                                  | M1                                          |
| `create-view`, `drop-view`                                    | `createView` / `dropView`; compatible OR REPLACE keeps the stable view ID, inferred outputs and dependencies                                                                                                                               | M1                                          |
| `create-enum`, native `drop-type`                             | named `createType` / `dropType`; columns and casts resolve the immutable catalog, preserving quoted names                                                                                                                                  | catalog stage 2                             |
| `create-trigger`, `drop-trigger`                              | MCAT trigger definitions and typed OLD/NEW body bindings (runtime integration separate)                                                                                                                                                    | DDL                                         |
| `transaction`                                                 | `LoweredTransactionControl`                                                                                                                                                                                                                | M1                                          |
| `set`, `show`                                                 | `LoweredUtility`                                                                                                                                                                                                                           | M1                                          |

IF [NOT] EXISTS is decided at lowering against the catalog version, so a no-op DDL lowers to
`change: null`. The plan is valid only at that version, so this is exact.

## Rules that cross tracks

- **Keys.** `keyLookup` keys are cast to the index column types. A constant that does not fit
  the column type (`int4_col = 5000000000`) makes the conjunct false (an empty lookup), as
  PostgreSQL's cross-type comparison does; a placeholder takes the column type by position, so
  an out-of-range value is a bind error, as in PostgreSQL.
- **Ranges** use an index only when it is `ordered` (never an enum's `equality` index) and the
  comparison's collation is the default byte order (null or `"C"`, C8). Anything else is a scan
  with a filter, pruned by page bounds. The fraction read comes from the column's bounds
  (linear interpolation) when statistics have them, else PostgreSQL's defaults: 0.005 for `=`,
  1/3 for one inequality, 0.005 for a closed range.
- **Defaults** are lowered into insert input (ir/rules.ts). Generated columns have NULL
  placeholders and `deferGenerated`; the admitted statement rule scope evaluates them before
  native writes and RETURNING, together with NOT NULL/CHECK ordering. UPDATE includes generated
  IDs in `assigned`; native FK actions use the same bindings through statement end.
- **Result descriptors** (lower/result.ts): `sqlType` as PostgreSQL prints it; int64 renders
  `bigint` except COUNT, SUM(int2/int4), ROW_NUMBER, RANK, DENSE_RANK (`number`); SUM(int8) is
  `decimal(null, 0)` rendered `bigint` (D2, R16).
- **Costs.** Join order from `ExecutorCosts` (ir/costs.ts) × statistics (lower/statistics.ts):
  every left-deep connected order up to 8 relations, greedy above; outer, semi and anti joins
  keep the front end's relative order. An equality join keeps `L × R / max(NDV)` rows, where a
  unique key's NDV is its table's rows and a column without statistics has 200 (PostgreSQL's
  default), which never outweighs a known count. The smaller side is the hash build side.
- **Re-planning.** Owner cache key (text, catalog version); `statisticsDrifted(basis)` on each hit.

## Front-end changes

### Done: declared numeric widths (C5) and character widths (R17.4)

- `compileWithDeclaredTypes(compile)` (engine/query.ts): inside it, numeric column definitions
  (CREATE TABLE, ADD COLUMN, JSON_TABLE COLUMNS) and numeric CAST / `::` targets (including
  `$1::int2[]`) carry `declaredTypeName`, PostgreSQL's canonical name: `smallint`, `integer`,
  `bigint`, `real`, `double precision`. SERIAL / BIGSERIAL / SMALLSERIAL → integer / bigint /
  smallint; `FLOAT(p)` → `real` for p ≤ 24, else `double precision`. Character columns and
  targets carry `declaredLength`: VARCHAR(n) / CHARACTER VARYING(n) as `{ length: n, fixed:
false }`, CHAR(n) / CHARACTER(n) as fixed, CHAR alone as CHAR(1).
- Outside the scope, which is every compile the current engine does, the parser output is
  unchanged: no field is added. A field the engine merely ignored would not have been enough:
  its query identity and the vector binder's expression signatures are structural, so
  `SELECT CAST(a AS SMALLINT) … GROUP BY CAST(a AS BIGINT)` (accepted today) would have failed
  with "must appear in GROUP BY". Under the scope that difference is intended: PostgreSQL treats
  those as different expressions.
- Proof: `engine/declared-types.test.ts` (names under the scope; no field outside it; no stored
  field; identical results, including that GROUP BY case, which also passes on the parent
  commit), and the front end's suites, unchanged and green: `query`, `optimizer`, `decorrelate`,
  `postgres-sql-surface`, `postgres-sql-expressions`, `sql-conformance`, `sql-statements`,
  `sql-semantics`, `sql-mutation-conformance`, `query-cache`, `schema` (12 files, 460 tests).
- Cost: the shipped parser grows by the name table and the scope (main entry about +0.6 KiB raw,
  +0.2 KiB gzip; tarball +588 bytes). The bundle and tarball ratchets in `tree-shaking.test.ts`
  and `scripts/package-shape.test.ts` record the new measurements.

### Also done in Phase 2 increment 1

- **Shape passes.** `prepareColumnarShape(plan, columnsOf)` (engine/query.ts) exports the passes
  `createPreparedColumnarQuery` runs, in its order; the current engine still calls its own copy
  (unchanged). The domain-literal pass is not needed: lowering types constants by context.
- **Sequence names** resolve from `CatalogView.sequences` in lowering; no front-end change.
- **Array element names.** `physicalTypeOfName` accepts `FLOAT`, `CHAR`, `CHARACTER`, `STRING`,
  `DATETIME` (contracts amendment).

### Still needed

1. **Done in lowering: access mode.** The front end still drops `READ ONLY`; lowering reads it
   from the statement's words (a parsed transaction statement holds only keywords), so the
   shipped parser is unchanged (R11.2).
2. **RETURNING from FROM / USING sources.** `UPDATE c … FROM o … RETURNING o.qty` and
   `DELETE FROM c USING o … RETURNING o.qty` are refused by the parser ("RETURNING qualifier
   must name the target table"); PostgreSQL returns them. Lowering already carries the source
   columns (`modify.passthrough`), so only the parser check must go.
3. **Fixed in the shipped engine, pending merge** (branch `fix/full-join-order-by`, R24.3):
   ORDER BY a qualified unselected column (`ORDER BY c.id` sorted by a selected `o.id`, FULL JOIN
   and windows); a correlated aggregate subquery's LIMIT / OFFSET applied before aggregating
   (review B6-p2b 1); EXISTS over a correlated aggregate; DISTINCT ON with an ORDER BY that does
   not lead with its expressions (42P10, review B6-p2b 4) and DISTINCT ON ordinals. Lowering
   receives the corrected front end once that branch is on main.
4. **Correlated shapes the front end refuses** before lowering sees them, so they are not
   `apply` yet: a correlated subquery in HAVING, in a grouped select list or nested in another
   subquery's select list ("Correlated subqueries are supported only as top-level WHERE
   conditions"), with GROUP BY or HAVING inside it, and DISTINCT inside a correlated scalar
   subquery. PostgreSQL accepts these correlated forms.

The typed preparation path supports FULL JOIN after another join, FULL JOIN under windows, and
NATURAL FULL JOIN. These are covered by `testing/lower-m3-joins.test.ts` through the real executor
and PostgreSQL. The shipped executor still uses its sole-FULL-join rewrite and refuses NATURAL
FULL JOIN; its restrictions are not restrictions of typed lowering. NATURAL RIGHT JOIN remains
refused by typed preparation.

## Contract requests

### Landed (contracts amendment, R17.4–R17.6)

- IR (`ir/ir.ts`), all additive: ON CONFLICT `arbiters` (`indexId` kept as `arbiters[0]` or −1);
  modify kind `merge` with `MergeSpec`; the `input` relation for batch writes; `indexRange`;
  `keyLookup.emitLocator`; `modify.passthrough` and the read rules for ON CONFLICT and
  RETURNING; the mark-join output; `cast.assignment` (22001 instead of truncation).
- `ir/functions.ts`: every `call.fn` with its overloads, strictness, volatility, implicit casts
  and preferred types. The executor implements exactly these overloads.
- `ir/rules.ts` and `ir/costs.ts` are the single definitions of `TableRuleExpressions` (with
  `defaults`) and `ExecutorCosts`; exec/ re-exports them.
- `next/errors.ts`: the one `UnsupportedPlanError` (stage, construct); exec/ re-exports it.
- `types.ts`: `TextType.maxLength` / `fixed`, `SqlTypeDescriptor.declaredLength`.

### Write path (access/; B3 Phase 2, R17.7)

1. **Owned sequences.** `TableInput` column `identity: { start, increment } | null`: the write
   path creates the owned sequence with the table and sets `identitySequence` and `ownedBy`.
   SERIAL, BY DEFAULT and ALWAYS IDENTITY lower to this path. ALWAYS retains a durable
   assignment-mode flag; non-DEFAULT user values refuse428C9. Sequence options refuse0A000. Schema counters also retain explicit-value advancement semantics.
2. **Self-referencing foreign keys.** `TableInput.foreignKeys[].parentTableId` accepts `"self"`.
   SQL resolves its own PRIMARY/UNIQUE declaration before catalog IDs are assigned.
3. **Enum types** in the catalog (`TypeDef { id, name, labels }`, `createType` / `dropType`).
   SQL CREATE/DROP and enum casts resolve these identities. Closed DSL text sets remain TEXT
   restrictions, so they keep text ordering rather than enum declaration ordering.
4. **Planning statistics**: a synchronous per-table summary at the current root (live rows; per
   column null count, bounds, distinct estimate, average width) for `PlanningStatistics`.
5. **VARCHAR(n) on write** (R17.4): lowering puts an assignment cast on every written value, so
   SQL writes raise 22001; the write path may also check `maxLength` for writes it makes itself.

### Executor (exec/; B4 Phase 2)

1. Kernels for `ir/functions.ts`, `cast.assignment`, the `input` relation (batches supplied with
   `ExecuteRequest`), `indexRange`, `keyLookup.emitLocator`, `modify.passthrough`, and ON CONFLICT
   over `arbiters`.
2. Defaults in `TableRuleExpressions` read the statement clock as `param` slot 0 (ir/rules.ts).

### Owner (owner/; B5)

1. `WireColumnMeta` is `ResultColumn` (lower/result.ts); `render` may be `"bigint"` on a
   `decimal(null, 0)` column (SUM(int8)).
2. `PlannedStatement` comes from `LoweredStatement` (kind, columns, parameters,
   `controlsTransaction`, `catalogVersion`); `readSet` is `reads`.
3. Schema-DSL tables lower through `Lowerer.lowerSchemaTable` (R17.3 widths).

## Decided (R17)

1. int8 renders `bigint` only when an operand is bigint-rendered (BIGINT column, SUM(bigint),
   CAST AS BIGINT, bigint parameter); otherwise `number`. `COUNT(*) + 1` is `number`.
2. SUM(int8) is exact, `decimal(null, 0)` rendered `bigint`.
3. Schema DSL: `column.integer()` → INTEGER, `column.number()` → DOUBLE PRECISION.
4. VARCHAR(n) / CHAR(n) widths are kept, printed (`character varying(n)`, `character(n)`) and
   enforced on write (22001). CHAR(n) is not blank-padded: a documented divergence.

## Real executor integration

B6's reviewed lowering is the authority for scalar, set, recursive and locking plans as well as
joins and windows. B7 adds exact real-executor campaigns, byte-collation join keys, completed
outer-join WHERE placement, and uncorrelated EXISTS/IN marks that avoid unsupported apply.
The catalogue executes every cell it can and records each remaining refusal by class; its data
stays frozen. The authorized S_q7/guide-4/guide-5 refreeze only casts ROUND inputs to NUMERIC;
the harness reverses those corrections to verify the original whole-catalogue fingerprint.
The old FLOAT8/int4 overload remains a legacy extension planned for removal at cutover under R19.

Frame offsets follow PostgreSQL execution timing: ROWS/GROUPS and NULL offsets validate when
WindowAgg starts; negative/NaN RANGE values validate at non-NULL comparisons. Ranking frames
are discarded after typing when PostgreSQL optimizes them away. LIMIT 0 never starts validation.
Generated real-executor and resident/streamed campaigns cover empty and NULL-only inputs.

## Ordered sets (M3)

Numeric `percentile_cont`, `percentile_disc` and `mode` lower to `AggregateCall` using the R19
signatures: direct percentile fractions are in `args`, evaluated once per group; the sorted
input is the single `orderBy` key. `mode` has no direct arguments. Continuous inputs coerce to
float8 and produce float8; discrete/mode results preserve the ordered input type. Fractions
outside [0, 1], including NaN, give PostgreSQL's 22003 at execution, even for an empty scalar
aggregate. LIMIT 0 does not evaluate the aggregate. NULL fractions and no non-NULL values
produce NULL. NULL ordered inputs do not contribute to positions or mode counts.

Execution is isolated in `exec/agg/ordered-set.ts`. A shared external sort orders groups, then
one shared sort per ordered call holds or spills the current group's values. Values and result
copies are charged before allocation. Each sort keeps its own fixed minimum and an independent
loan owner, reserved before the plan holds fixed buffers. The operator retains borrowed spill charges through
cancellation/drain and uses the shared task clock. No unbounded group-to-array map is built.

Current explicit capability limits: numeric ordered inputs, constant/parameter direct fractions,
ordered-set-only aggregate lists. Array fractions, group-key direct fractions, interval
interpolation and mixed ordinary/ordered-set lists are refused with typed UnsupportedPlanError.
PG comparisons use real storage/executor tests; REAL's and wide BIGINT's differences from the
shipped number model have narrow independent R21 witnesses in `testing/divergences.ts`.

## Numeric ROUND execution

The R19 `round(numeric,int4)` overload executes through `exec/kernels/round.ts`.
It matches PostgreSQL's half-away-from-zero rounding, negative scales, strict NULLs,
NaN/infinity propagation, display-scale clamp and numeric-overflow error. The scalar
kernel has fixed charged scratch and charges wide results before construction; reused
batches release previous wide results. One-argument numeric and float8 ROUND remain
explicit execution refusals. Corrected S_q7 and guide-4/5 execute against original PG
and shipped-engine rows; no new-core tolerance or changed data is used.

Unary numeric spellings are classified by signed magnitude before overload resolution.
The parser's unary-prefix form is kept distinct from explicit arithmetic: `-2147483648`
is int4, but `(-1) * 2147483648` is int8. Decimal spellings and explicit casts keep their
PostgreSQL types; integer arithmetic folding still preserves the resolved call type.

The literal plan-cache scanner uses these signed integer ranges too, including both
minima. Lifted slots and the client's own parameter types agree with the original
PG-typed expression; decimal spellings and nonliteral arithmetic stay unlifted.

## Frozen catalogue

All **66/66** cells now lower and execute against PGlite and the shipped engine. Frozen SQL
and data are unchanged by JSON aggregation. The refusal registries are empty; this does not
claim every SQL form outside the frozen catalogue. Unordered JSON aggregate authorities pin
PG to the measured input order for those shapes. PG wire JSON text is compared exactly;
the shipped compact-text witness is separate and guarded against removing NULL members.

Canonical DATE literals now lower directly to epoch-day vectors using the binder's shared
canonical parser. The shipped SQL front end still limits DATE literal spelling to AD years
0001..9999; moving the parser does not expand that syntax. The physical parser/binder continues
to accept its full date range, BC and infinities.

Constant JSON_TABLE rows retain their declared types, including NULL-only prefixes and empty
sources. A literal-only UNION ALL (including this front-end desugar) folds to one `values` bag,
keeping order and duplicates. This rewrite neither evaluates scalar calls nor implements
UNION DISTINCT, INTERSECT or arbitrary set execution. EXCEPT uses its own hash-count executor.

Timestamp and timestamptz DATE_TRUNC execute in the fixed UTC session (C4), with PostgreSQL's
units/aliases, integer microseconds, calendar boundaries, BC dates, infinity propagation and
unit/range errors. The interval overload stays a typed execution refusal. This does not add
non-UTC sessions or the three-argument timestamptz overload to R19.

The monthly guide-13/17 authority queries pin PostgreSQL's floating SUM input to order_id ASC,
matching the verified stored scan and stable per-group updates. Guide-17's LAG stage emits
month ASC before its global SUM, so the PG global SUM uses that full-frame order too. The
frozen SQL remains unchanged. Unordered PostgreSQL float sums may choose a different input
order; these comparisons use explicit orders rather than a numerical tolerance.

## Temporal scalar execution

DATE subtraction returns int4 days. Timestamp/timestamptz subtraction returns a finite INTERVAL
with zero months and PostgreSQL's `interval_justify_hours` day/remainder fields; negative
remainders truncate toward zero. Wide inputs subtract as exact BigInts and int64 difference
overflow gives 22008. Infinite DATE subtraction and equal infinite timestamps give PG's 22008.
Other timestamp differences that would produce an infinite INTERVAL stay typed execution
refusals; no interval-infinity writer encoding or stored-format meaning is introduced.

DATE, TIMESTAMP, TIMESTAMPTZ and finite INTERVAL cast to unbounded TEXT in PostgreSQL's default
ISO date / postgres interval styles, with the fixed UTC zone. SQL timestamp text trims fraction
zeros and uses historical BC years; D1's ISO timestamp row-value format remains unchanged.
Mixed-sign intervals keep their months, days and microseconds as separate fields. Bounded TEXT
casts and infinite INTERVAL output remain explicit typed refusals.

The text kernels reserve bounded ASCII buffers before allocation (48 bytes per date/timestamp
slot, 128 per interval slot), reuse them and skip NULL/unselected garbage. Sparse and
nonascending selections keep monotone output offsets. Differential tests construct PG input
from independent ordinal date and interval fields and compare interval subtraction fields
directly, rather than judging arithmetic through its text renderer. Guide-3 now executes
unchanged against both PGlite and the shipped engine; guide-9 and guide-14/15 also execute unchanged.

SQL TIMESTAMP literals now retain their original spelling in a parser-only weak side table,
carried through plan cloning and structural identity. Lowering builds native microseconds from
calendar and fractional fields, rather than reconstructing them from the shipped parser's Date.
SQL TIMESTAMP ignores a written zone as PostgreSQL does; casts to the fixed-UTC zoned type keep
these microseconds. No published model field is added. Normal shipped parsing keeps its existing
Date values and precision. Short date/time spellings and BC fractions retain the shared front
end's validation; the native timestamp boundary is checked with 22008. Existing front-end syntax
and JS Date range limits remain; native vector coverage does not imply every native value is
expressible as a SQL literal. Generated SQL/API tests cover 0–6 fraction digits, microsecond
comparisons, differences, text, direct/derived/CTE/view/grouped/aggregate scopes, serialized timestamp defaults and wide years.

The native timestamp contract has fixed microsecond precision. Explicit TIMESTAMP/TIMESTAMPTZ
precision 6 is admitted; other precision modifiers on CAST targets or columns give a typed
lowering refusal (`columnType`, 0A000) until rounding and column precision constraints exist.
They must not inherit the shipped front end's silently ignored modifiers. Normal shipped
compilation retains its existing millisecond/ignored-precision behavior. The generated modifier
matrix checks every target spelling and both contexts against PG admission and the typed limit.

EXCEPT and EXCEPT ALL now execute using canonical SQL equality keys (NULLs compare as one
class), exact int64 left/right counts and the first left representative. Radix partition spill
uses the shared Pool/SpillIo and a reverse-linked on-disk page directory, so the page index does
not grow in RAM. A one-key collision pass guarantees progress when partition hashes collide.
Optional file write caches have one bounded shared allowance; exhaustion falls back to direct
page writes. Typed execution limits: 1–31 hash-key columns, no CHAR blank-padding equality or
locators. Plain JSON lacks equality and is rejected with PG 42883.
The same operator now runs INTERSECT [ALL] and distinct UNION (see README "Set operations"). Stored formats and shipped SQL
behavior are unchanged. Generated SQL and resident/spilled real-scratch campaigns compare
multiplicities, NULLs and representative float/NUMERIC/INTERVAL output exactly with PGlite.
Wide EXCEPT rows preflight key encoding, the copied key and representative together. Spill
pages borrow the input row rather than retaining a second staging arena. Recursive joins
preflight page/key work and pin the complete single-row table/replay transition until its
buffers close; dead key encodings retire before staging/output. Competing-grant generators
compare native and lowered SQL with PGlite, including collision fallback and every join kind.
Repeated key indexes, asymmetric duplicate predicates and encoded MARK correlation prefixes
carry their complete key-position bounds through chunk load, table build, replay and restore.
These bounds follow the selected key columns, not unrelated payloads. Spill-page and saved
key statistics cover distinct-key partition forwarding as well as collision/chunk fallback.
The independent result-sink width bound for two large parameter-derived join outputs remains
an admission-owner limitation (B6-join-result-admission handoff); it is not masked by a new
set/join refusal. The operator/tape resident-state proof excludes backend implementation costs; shared scratch
control credit is admitted separately.

## JSON extraction

The private rebuild executes JSON `->` and `->>` with text keys and int4 array indexes,
including negative indexes. int2 selectors widen to int4; boolean, NUMERIC and int8 selectors
give PostgreSQL's 42883. Raw JSON keeps its original number spelling, duplicate keys and
whitespace; text extraction decodes strings and maps JSON null to SQL NULL. Object lookups use
the last matching key. Missing paths and mismatched container types return SQL NULL, as in PG.
The guide-9 SQL and datasets are unchanged: it now executes against PGlite and the shipped
engine. The remaining frozen-catalogue refusals are guide-7/8 construction and aggregation.

Projection/filter extraction runs one borrowed row at a time with a prepaid input-sized
workspace, checks the shared task clock, and retains its source until downstream readiness.
Text-to-JSON validation preserves source bytes. Source provenance is followed through VALUES,
views, CTEs and projections; document parameters, lazy init values and expanding scalar sources
without a stable input envelope stay typed execution refusals. Non-NULL JSON materialized by
the shipped front end (JSON_TABLE JSON columns) stays a
typed lowering refusal because that normalizer discards decimal scale and original spelling.
Use an explicit `'…'::JSON` literal for exact extraction. JSON expressions mixed with volatile
evaluation also stay refused.

The private rebuild also executes `text::JSONB`, JSONB `->`/`->>` and `JSONB::text`. It preserves
exact decimal digits and display scale, normalizes object keys in PostgreSQL's UTF8-length/byte
order, keeps the last duplicate, and handles scalar integer selectors 0/-1 as PostgreSQL does.
Invalid input retains PG's JSON, Unicode and numeric SQLSTATEs. A tiny numeric exponent may
expand, so this path counts before allocation and checkpoints completed output plus unread input
as bounded native spill fragments. It retires producer credit before FIFO, cancellable re-admission
through B4's shared idle pool. Owned parameter bindings survive that handoff. Delivery uses a
separately admitted single-row buffer; it neither reopens consumed sources nor replays completed rows.
Filter/LIMIT demand and the stream position of row data errors survive the checkpoint; cancellation
and storage faults still unwind immediately.
Unary, EXCEPT, supported join and window parents share the same JSON/hybrid-aggregate
checkpoint controller. Only retaining ancestors participate; consumed join builds are not reopened.
Checkpointable windows use their complete native initial minimum and separately admitted restore
workspace before copying. They retain ordinary fast routes through empty-prefix handoffs
and until a nonempty cut or grouped pressure fallback; only then is peer-stable input converted to ordinal continuation. Both producer kinds retain one shared idle account and cleanup ownership
through cancellation, I/O faults and concurrent continuations.
Document parameters, lazy init values, foreign expanding document producers, front-end materialized
JSON/JSONB literals and JSON ↔ JSONB casts remain explicit refusals. JSON paths remain separate work. JSON aggregation and whole-row JSON rendering now enable
guide-7/8 (66/66 execute).
Canonicalization uses bounded scratch and iterative traversal, with quadratic CPU for wide objects;
there is no claimed wide-object speedup. No published engine behavior or stored format changes here.

The R21 registry records the shipped engine's canonicalized number-text difference for literal
JSON decimals with a zero fractional part. Generated checks require the native result to match
PG's original JSON extraction and the shipped result to match an independent PG int4::text
witness. Its matcher rejects unrelated wrong values; no tolerance or native-result waiver is used.

## Calendar and recursive execution

Date/timestamp/timestamptz plus or minus a finite interval now executes in fixed UTC. The
kernel clamps the month, adds calendar days, then adds exact integer microseconds. Each
calendar stage is range-checked before a later field can cancel it, as in PostgreSQL. Finite
interval EXTRACT returns exact NUMERIC coefficients and PG display scales; interval comparisons
use PG's 30-day-month duration, including NULL and infinity ordering. Infinite interval
arithmetic/extraction, date/time EXTRACT overloads and dynamic TEXT-to-INTERVAL casts remain
typed execution refusals.

Only the native parser records the original INTERVAL arithmetic text and GENERATE_SERIES arity
in private weak side tables, copied through query clones and included in expression identity.
User DATE_ADD calls remain refused; normal shipped parsing and execution are unchanged. The
shared SQL literal parser's existing safe-integer interval field limit still applies.

Integer and timestamp GENERATE_SERIES in FROM uses a dedicated streaming operator with prepaid fixed
batches, shared task-clock yields, cancellation and downstream demand. Original arity resolves
against the R19 table before default-step synthesis. NULL arguments produce no rows; a zero
step gives 22023 when demanded. Numeric series and timezone-argument series remain refused.
There is no hidden row cap. PG materializes a FROM FunctionScan before LIMIT; the huge-range
prefix check therefore uses a finite PG prefix witness, while >100,000-row counts use identical
SQL against PG.

WITH RECURSIVE takes any query expression, split and checked as PostgreSQL does
(`engine/recursive-cte.ts`: 42P19, 0A000) with columns of the non-recursive term's types (42804).
`lower/recursive.ts` puts the work rows on the probe side of inner joins and names an index that
covers a join's keys. The step runs once for all levels when the work rows only pass projections,
filters and joins they probe, and once per level otherwise; build sides stay for the recursion.
Two work queues of any column types alternate between levels and spill wider frontiers through the
shared pool. A fixed-size binary carry directory preserves FIFO page and row order without a
resident page-reference list. UNION keeps the rows seen in GROUP BY's hash table, which cannot
spill (53200). Task yields, cancellation and demand continue across levels. All I/O/consumer
borrows settle before cleanup. There is no recursion-depth cap.

A text or JSON aggregate inside a recursion remains an explicit typed execution refusal.
The scratch backend's existing extent-directory bookkeeping remains outside this operator's
fixed metadata proof. Real browser I/O and process RSS are not proved by the memory-service and
ScratchSpillService/SimBackend properties. Under completely full ordinary memory, main's shared
aggregate may refuse its 12-byte output; the recursive pressure property leaves 64 KiB for that
existing output allocation. It still prevents optional spill-buffer growth. No recursive-specific
refusal masks this separate shared aggregate issue.

The unchanged guide-15 native result is compared to PostgreSQL's NUMERIC output. Only the
independent shipped-engine witness casts busy_hours to float8, matching the current engine's
EXTRACT type (R21). No tolerance or frozen-SQL correction is used.

### DATE_PART and EXTRACT

`DATE_PART` has its own R19 overloads returning `float8`; PostgreSQL 14+ `EXTRACT` returns
`NUMERIC`. Native-only private call provenance survives child rewrites, clones and expression
identity without a public model field. Finite interval DATE_PART uses PostgreSQL's float8
operation order, including second/millisecond fractions and epoch cancellation; it does not
convert the exact EXTRACT result after evaluation. Date/time DATE_PART kernels remain typed
execution refusals. Its float8 type still rejects two-argument ROUND at lowering, as PostgreSQL
does, including over date/timestamp arguments whose execution is not implemented yet.

Typed scalar JSON construction now executes: SQL `JSON_OBJECT(KEY … VALUE …)` / `JSON_ARRAY`,
`json_build_object` / `json_build_array` and their JSONB variants, plus single-value `to_json`
and `to_jsonb`. Each argument retains its own physical type. JSON preserves pair order,
duplicates, spaces and exact NUMERIC display scale; JSONB uses the existing canonicalizer.
SQL array construction omits NULLs by default; build-array retains them. SQL/JSON selects
JSONB output when a value argument is JSONB. Output and temporary buffers are counted/charged
before allocation and use the existing JSON growth handoff, including cancellable re-admission.
Scalar BOOL, integer, floating, NUMERIC, TEXT/enum, JSON, DATE, TIMESTAMP and finite INTERVAL
values are supported. Float rendering uses PostgreSQL's open binary rounding interval,
closest shortest decimal with ties to even, and float4/float8 exponent thresholds. JSONB parses
that exact decimal output; it does not round through a JavaScript number or use the lower
precision float-to-NUMERIC cast. Subnormal values and signed zero follow PostgreSQL.
Array/UUID/BYTEA value kernels retain typed refusals. JSON_OBJECT's array overload syntax is not
supported. Existing document-provenance and volatile-expression limits remain. Whole-row values
are accepted only by JSON consumers, with a private record category through derived projections;
bare record output and other record operations remain typed refusals.

#### JSON value admission and delivery

A completed variable-width JSON row is reconstructed directly into tight, result-owned buffers.
Those buffers transfer to the result frame without another payload copy or a free/reacquire gap;
consumer credit releases them. The delivery recipe reserves **two serialized row sizes**, plus
bounded I/O, fixed metadata, already-owned parameters and any retaining parent's actual minimum.
For a direct scalar value this is a 2× serialized-byte envelope, not a multiplier on every
intermediate expression. An unfinished expression frontier separately admits its restored input
and builder. Consumed nested values are retired; JSONB key comparison decodes keys in constant
space and validation stacks grow only with actual nesting.

A value whose complete irreducible recipe exceeds the whole governor cap gets typed `53200`.
Transient pressure instead waits cancellably after handing off the old graph. The generated cap
property proves the two-row + owned-parameter size law, executes its largest fitting value, and
checks the first value above it. Repeated aliases count their actual output columns once. Other
simultaneously retained plan state can require additional space; this does not promise arbitrary
joins, deeply nested documents or wide JS NUMERIC/array output under a universal 2× whole-query
bound. Wide JS NUMERIC coefficients keep their charged per-field copy without copying the
JSON sibling again. Encoded array fields already use transferable variable-width bytes.
Existing oversized-parameter execution checks remain unchanged.

Float serialization reuses native nearest-shortest digits on the proven common path. Binary64
values below 2^53 cannot have a shortest decimal at an excluded binary midpoint; larger values
retain the exact interval fallback. Binary32 candidates must lie strictly inside exact binary64
midpoints; asymmetric power-of-two intervals and uncertain decimal ties use the same fallback.
PG notation is applied without parsing a chosen binary64 decimal back through Number. No copied
Ryu tables, per-row BigInt interval search on the ordinary path, or new admission allowance.

Partial result ownership survives pending checkpoint I/O, cancellation and faults until that I/O
settles. Offered frames own their backing storage until credit; foreign grants and reusable slabs
remain ineligible for adoption. The ephemeral checkpoint descriptors do not change stored formats.

#### JSON aggregation and records

`json_agg`, `jsonb_agg`, SQL `JSON_ARRAYAGG`, `json_object_agg` and `jsonb_object_agg` execute
with aggregate-local ORDER BY and FILTER. FILTER masks both argument and ordering evaluation,
so rejected rows do not raise their conversion errors; filter errors precede value errors.
Strict and unique object variants retain PostgreSQL's
NULL-key, duplicate-key and transition-error order. SQL array aggregation omits SQL NULLs by
default; ordinary arrays retain them. Empty input is SQL NULL; strict nonempty all-NULL input
produces an empty array/object. JSON object text keeps duplicates, key order and PG spacing;
JSONB orders keys by UTF8 length then bytes and retains the last non-skipped value. Numeric
scale, float spelling, escapes and record separators follow PG exactly. ROW_TO_JSON (including
its spacing argument), TO_JSON(record), TO_JSONB(record), nested ROW values, and absent outer
rows preserve their distinct NULL rules. A present all-NULL row remains an object. Record
labels retain their declared spelling, duplicates and quoted identifier identity through derived
queries, CTEs, wildcard expansion and projection rewrites; unique binding ids stay separate.

Only one group and bounded fragments are resident. Values append to native BYTES pages with
file-backed links; key/value/order sorts use the shared spill service and task clock. JSONB
object values are converted in input order before the key-selection sort. No per-group or
per-value page-reference array grows with input. COUNT/SUM/AVG/MIN/MAX/boolean scalar siblings
share the existing charged accumulators one group at a time. JSONB and SQL-array grouping
keys use PostgreSQL semantic equality, including numeric scale differences and NULL array
elements. Comparisons charge both decoded operands before allocating either. Wide representative
keys spill between rows and restore inside a complete prepaid read/compare/write step, so no
progress loan survives from one input row to the next. Plain JSON grouping reports
PostgreSQL's `42883`. Ordered/distinct scalar siblings,
DISTINCT object aggregates, DISTINCT JSONB/composite inputs, grouping sets, windowed JSON
aggregates and SQL/JSON RETURNING/NULL policy clauses remain unsupported. Typed scalar array
DISTINCT honors PG ordering; plain JSON has no equality operator (42883).

A final single serialized aggregate value is checked against **cap / 2** as it streams: equality
fits; its next byte reports typed 53200 with the exact requested two-copy size. Intermediate
JSONB duplicate values spill and are not mistaken for the final value. Completed aggregate rows
are streamed into result-owned buffers and transferred without another payload copy. A proved
canonical JSONB-to-TEXT cast (or representation-preserving JSON-to-TEXT) forwards ownership;
raw JSONB scans/literals still canonicalize. Only file delivery survives the cut, so its physical
reservation is a project, profiled as the aggregate, with no retired sort-progress loans.

The fixed JSON transition workspace admits a tiny `json_agg`, `jsonb_agg` or `json_object_agg`
under a 4 MiB complete query cap. JSONB object key deduplication retains the shared sort
recipe; the small-cap suite uses 8..10 MiB
for that family. Semantic source operands use a measured one-row bound rather than multiplying
a whole batch-sized read floor. Owned delivery includes its exact frame metadata alongside
the transferred payload.

Other retaining parents keep their actual native minima/progress reservations; this is not a
2x whole-query bound for arbitrary compositions. The independent boundary generator uses
16..20 MiB caps and actual storage; the pressure family uses 64 MiB because its existing EXCEPT
and extraction recipe exceeds 32 MiB. A competing native grant fills all remaining credit,
including reserve, proving waits/cancellation without reducing history sizes or seed counts.
Direct EXCEPT of multi-MiB TEXT under forced pressure retains a pre-existing compound-loan bug,
reproduced without JSON on base 96448f6b; no JSON-specific refusal masks it. See the B6 EXCEPT
progress-loan handoff for the separate reproducer. Private ephemeral pages do not change a
supported stored format or require migration.

JSON aggregate semantic grouping admission measures each grouping-key column independently
from payload columns, including literal, owned-parameter, source and restored JSON fields.
The 24-byte/JSONB-byte and 32-byte/array-byte decoded-key allowances apply to the two
key operands, while unrelated payloads retain their ordinary row-copy reservation.
Internal JSON aggregate sorts and the boundary comparator share one charged column-pair
workspace. Comparisons decode at most two values of one key at a time, drop them before
the next key, and release the workspace before downstream work. Ordinary admitted sort
caches remain available during sorting; a completed resident JSON sort drops its cached
trees and unused ordinary growth before yielding to the aggregate's own comparison.
The initially admitted minimum stays protected. Progress loans never become retained
decoded caches. The host
reserves the maximum pair once, not a sum over columns or helper lanes. Raw-row/page IO
remains separately charged to each actual consumer, and later delivery phases do not
inherit the decoded workspace. Ordinary-only grouping keeps its existing admission bound;
encoded variable-key sorts and wide NUMERIC keep their existing compound IO envelope. A proven single input row needs
no boundary comparator. Text, bytea and enum array boundaries compare bounded encoded
element views instead of building another pair of decoded arrays; the grouping sort
still funds its decoded operands. Numeric and interval arrays retain semantic comparison.
Generated 10/16 MiB controls include 64 KiB literal JSONB keys, four distinct keys and
wide stored JSONB/SQL-array keys while competing grants occupy all remaining credit.
Separate 32 MiB histories add an aggregate ORDER BY using the same wide structural key:
its second sort uses the same shared column-pair workspace when caches cannot fit. Additional
32 MiB histories reoccupy credit after the aggregate cut and exercise outer structural
ORDER BY and window keys. Window controls use 60–64 KiB JSONB /6–6.5 KiB array keys:
larger structural window keys hit the pre-existing native peer-flag allocation failure
under competing credit (also reproduced on 55684d20 at 128 MiB), routed to the window owner.
Those native consumers fund their own decoded operands;
the semantic allowance is never carried as a global checkpoint envelope. Before aggregate
outputs exist, outer structural consumers keep their native step bound; after checkpoint,
their actual field widths replace it. An unrelated source prefix or literal is not an
aggregate output width. Generated 12/16 MiB histories cover tiny/large opaque JSONB results
under competing credit. Scalar
aggregate ORDER BY lanes never inherit structural grouping-key decoder workspace.

#### Memory-source admission retry

When the ordinary complete plan exceeds its cap, a query may acquire an explicit
read recipe for a single resident memory chunk. The write owner retains and charges
that existing storage through publication; the reader pays for caller-owned outputs
and copy scratch, without reserving a hypothetical maximum root and directory.
The exact prepared table is reused in sizing and execution, including across producer
handoffs, and the lease closes after native query work drains. Ordinary `readHint`
calls still acquire no chunk borrow. Closing a recipe invalidates its lower-cost hints.
Closing the write path stops writers but does not release caller-owned read snapshots.
Its existing native row account, arena pool and resident rows pass to the older-reader
release fence; unused account headroom returns immediately. Borrowed data stays charged
through an in-flight scan, and the last pin releases the account without a copy or new
admission. The write close does not wait on readers that may themselves be awaiting it.
An already-published memory segment instead uses the ordinary validated stored-group
recipe, retaining the old snapshot's visible prefix. Stored null-count pruning uses
the complete physical group's row count, not the shorter visible prefix.

This fallback does not run for already-fitting plans. Multi-chunk or mixed live sources
retain their previous conservative publication envelope; this change does not add a
source checkpoint/re-admission protocol. It does not change the writer's publication
algorithm or stored formats. The independently fixed recycleLog regression remains
covered by the wide-row storage suite. Generated
PGlite checks cover 1–8 wide JSONB columns, ASCII/UTF8, 1–8 rows at 16/64 MiB, admission
cancellation, publication with invisible NULL rows, actual stored-root IO, and multiple
JSON producers through EXCEPT. Paired main controls assert no peak increase.

The step-peak generator covers 1–16 literal/computed grouping keys at 16 MiB, and stored
JSONB/SQL-array shapes with 1–4 keys, bounded to 256 KiB total source-prefix bytes with
metadata margin and at most 128 KiB key text per row (literal/computed key text retains 256 KiB).
Stored histories with 64 KiB payloads use two equal-key rows to stay inside the supported
source-prefix admission domain while preserving aggregate ORDER BY; tiny payloads retain 2–17 rows. Seeds, six histories per key/seed, and the four explicit examples stay fixed. The pinned six-wide-stored-JSONB case now runs at 16 MiB: the recycleLog and source
admission blockers reproduced on 477c3794 are fixed on integrated main. This keeps the
original stored regression alongside the broader bounded generator, without claiming
universal storage-fold or source-admission correctness.

Known admission limit: a single large nested JSONB literal grouping key can still
over-reserve fixed/helper workspace at a 16 MiB cap, even though its decoded pair
allowance is below the cap. Such a plan can report the existing typed 53200
admission-size error. This predates the shared-pair path and remains a separate
memory-admission follow-up; the resident cache-lifetime fix runs after admission.

### Catalog ALTER and frozen view bindings (B6 stage2 review)

DROP COLUMN rebuilds positional catalog inputs from the kept stable column IDs, including
nested generated/CHECK dependencies. ADD COLUMN retains the named-enum type ID. Stored SQL
views capture definition-time source column IDs/order and referenced-view output prefixes
(MCAT view field7, family29). Wildcards, NATURAL/USING keys and source alias lists bind to those
schemas; later added columns and appended replacement outputs remain invisible to older views.
Checkpoint/WAL reopen uses the same binding. Historical unused column slots are not live
dependencies. Legacy internal view fixtures without binding metadata retain their old behavior;
new SQL CREATE/REPLACE always emits it. Column-alias projections can retain conservative column
dependencies; this does not make a wildcard expand against the later catalog.

Shipped-surface audit: GENERATED ALWAYS identity is accepted by the shipped engine as the
same counter as BY DEFAULT (including explicit values). Native ALWAYS instead retains its
PostgreSQL generation mode: explicit user values refuse428C9, DEFAULT/omission use the owned
sequence. INSERT/SELECT, UPDATE/upsert, MERGE and batch inputs share that rule; the published
counter alias remains unchanged. ALTER identity mode/options and OVERRIDING clauses still refuse. CREATE SEQUENCE options
(negative increment/CYCLE included) and ALTER TYPE ADD VALUE are already refused by the shipped
engine. Their native typed refusals remain; no extra support is claimed here.

### Shared row-rule execution (B6 / B5b)

`compileTableRules` retains validation-only immutable programs for the catalog cache. Its
optional fourth `{charge,capacity,signal}` argument or `bindTableRules` supplies statement-owned
CHECK/generated kernels. CHECK passes NULL, stops at the first physical row/constraint-name order,
and evaluates throwing expressions only when reached. Proven total comparisons use batched
kernels. Generated values are charged, flattened into result-owned buffers, preserve inactive
slots and include generated IDs when filtering dependent CHECKs. FK actions retain OLD wrappers
and use the same binding through statement.end(); CHECK errors roll the statement back.

`tableRuleMinimumBytes` measures fixed buffers only; variable output/coefficient growth remains
charged. Internal ExpressionMemoryError requires caller preflight/re-admission or cancellable
waiting, never a below-cap SQL refusal. B5b owns that DML routing and general modify enablement.
A live bound instance must not enter the evictable catalog RuleCache. Existing unsupported
expression overloads/casts still refuse at binding; defaults/clock/sequences stay caller-owned.
Generated assignment legality remains in lowering (428C9); FK recomputation is not a user
assignment. This module introduces no trigger firing or persisted-format change.

Row-rule SQL data errors use the same precise-replay gate as projections. Successful generated
batches remain vectorized; only a failing batch is re-evaluated by active row, generated column
order, NOT NULL, then CHECK constraint-name order (UTF8, independent of locale). An earlier
constraint can throw from generate() during replay; admission/cancellation/capability errors
never select replay. Statement rollback and the write path remain the caller's responsibility.

### ALWAYS identity persistence

MCAT column field15 `identityAlways` is semantic-required when present and must be true.
It requires a non-null integer owned identity without a generated expression, explicit default
or DSL advancement flag. Definition flags survive ALTER of unrelated columns, WAL/checkpoint
and reopen. Unknown-required-field handling fences earlier unreleased readers; this additive
record extension shares the unmerged stage2 development selector unit5/6/4. No released next/
predecessor exists. Native-only DEFAULT assignment markers cover upsert and MERGE; conflicting
identity/default/NULL declarations refuse42601. Existing generated-column assignment rules
and SQL BY DEFAULT/SERIAL explicit-value behavior are unchanged. Runtime sequence execution
remains the owner/executor's existing integration responsibility, not a generic DML enablement.

### Trigger current-prefix write seam (B6 / B5b)

`Statement.readOwn()` returns a separately owned native pin including the root statement's
writes, distinct from the internal constraint-check pin and the root start view. A body fully
consumes/spools its read input before mutation; concurrent reads and writes within one statement
are not supported. `TableWriteOptions.inputView` accepts only that statement's pins and resolves
UPDATE/DELETE locators in their view. Those writers bypass the ordinary start-view cache.
Released/foreign pins refuse, and root end/rollback invalidates all remaining body pins. Origin
tracking is weak; released snapshots do not accumulate in the statement's active-read set.
This is an internal adapter seam, not CREATE TRIGGER lowering or general DML enablement.

### Trigger definitions (B6 stage3 catalog unit)

CREATE/DROP TRIGGER lower to stable-ID catalog changes. MCAT family20 stores event/timing,
dialect1 and ordered body statements (family30), exact typed OLD/NEW bindings (31), and target
column dependencies (32). Counter9 and MCHG17/18 retain trigger identity across drop/recreate,
WAL and checkpoint. Source/target views, own-table writes, keyed INSERT targets, keyless mutation
targets, forbidden OLD/NEW, generated assignments and invalid target/defaults refuse before
admission. Schema changes cannot rename/drop/retype referenced columns, change positional INSERT
arity, remove required defaults or drop referenced targets/types/sequences. Dropping the owner
removes its triggers. Bodies retain every binding occurrence and SQL order. Unquoted trigger names fold to lowercase;
quoted names retain their spelling, as PostgreSQL requires for trigger-name ordering. Runtime firing and
the joint B5b AFTER/RI action hook are a separate integration unit; this catalog change does not
enable a generic modify path or change the shipped engine.

The resolved user-name prefix `RI_ConstraintTrigger_` is reserved for native system triggers
(42939). PostgreSQL and the shipped engine accept it: this is an explicit 1.0 refusal so native
durable RI IDs need not emulate PostgreSQL OIDs. Unquoted names fold before this check.

### Exact foreign-key action descriptors (B6 / B5b)

Native SQL preserves the five explicit PG actions for DELETE and UPDATE. Omitted ON UPDATE
is stored as `follow`, the documented product row-identity behavior (unlike PG NO ACTION).
Omitted SQL ON DELETE is stored as `noAction`; legacy schema inputs keep their declared
blocking action. MCAT foreignKey10 field9 is required `onUpdate`, with centralized enum
validation and ALTER/reopen retention. Parser provenance stays outside published compiled
DTOs; the schema metadata inspector retains the effective actions. Repeated ON DELETE or
ON UPDATE clauses refuse with42601. The shared row/command/RI consumer is B5b's execution
unit; storing/lowering these modes alone does not enable their execution.

### Trigger AFTER runtime component (B6)

The scalar-reference AfterQueue now spills with bounded FIFO epoch metadata and releases read
progress before callbacks. This component does not enable SQL trigger firing: the controller,
native registry and B5b Statement.end/RI consumer still need their joint end-to-end verification.
The typed binding component copies each unique OLD/NEW column once from a projected lease,
releases it before body execution, and preserves native numeric/temporal values without raw
parameter rebinding. The body query host and projected native reader remain pending. Accepted catalog/DDL behavior above is unchanged.

The shipped recursion boundary allows two derived write levels (primary → audit → mirror).
The runtime queue preserves signed budgets 1/0/-1 and supports up to three live frames,
each with its prepaid minimum. RI preserves budget. This is packet/frame coverage, not native SQL trigger enablement.

TriggerBodyRunner now owns a non-ending command's pin, copied bindings and sealed input reference.
It preserves the complete modification descriptor, retires parameters before writes, fences
input retirement before pin release, and propagates cancellation during cleanup. Its source
host remains injected; the compiled B5b provider, named controller and native end/RI integration
are still pending. This does not enable trigger SQL.

The private named TriggerController now merges user/RI row events and drains nested body
frames through the prepared runtime/body capability. Static native reach must supply its
live-frame and per-row ordering bounds. This is not a new lowering or SQL-execution capability:
the native registry/source/write provider and joint end-to-end campaign remain required.

### Catalog freeze audit: creation backfills

`lowerSchemaTable` retains explicit `CreateTableInput.backfill` as a typed length-one
`ColumnDef.missing` vector, including on CREATE. Native catalog planning keeps that vector;
absence remains SQL NULL. API fractional numbers and Date inputs use their declared physical
types. Generated-column/backfill combinations refuse before mutation. The constant-only
backfill boundary remains explicit: values requiring executor-only casts (for example UUID,
INTERVAL and JSONB) still refuse with 0A000; this unit does not evaluate runtime casts in lowering.
SQL's `ADD COLUMN ... DEFAULT` has no such boundary: lowering returns a default that is not a literal
as `LoweredDdl.added`, and the owner computes it when the statement runs (`owner/added-default.ts`).
`catalog-backfill-create.test.ts` compares shipped introspection and rows, with ordinary WAL
and native checkpoint reopen, continued writes and zero retained governor bytes.

### Catalog freeze audit: informational targets and descriptor reopen

Informational native FKs retain fallback parent/column names in MCAT10 fields10/11,
required-understanding when present. Live bindings remain stable IDs. Parent retirement
freezes the current labels; unrelated child ALTER and name reuse preserve the retired identity.
Missing or malformed retired descriptors are corruption. The shipped SQL parent-drop guard
currently blocks informational references too; native catalog retirement is tested separately,
using the shipped pre-drop descriptor as the label authority, with no SQL DROP parity claim.
`catalog-informational-names` covers ordinary reopen and continued DDL; the wire generator
checks paired fields/arity/names/flags. `catalog-freeze-types` fills ordinary WAL/checkpoint
coverage for every supported physical/logical descriptor, independently checking widths,
NUMERIC typmods, zones, JSON mode, array element type and enum label order before exact reopen.
No extension-policy proposal is implemented here; existing framing and gates are retained.

Initial managed-table creation forwards literal/generator backfills to the same typed
`tableInput` path. Each generator runs once per create, and its value (never the function)
survives WAL/native reopen. Identical migrations do not rerun it. SQL REAL defaults of an added
column use the executor's cast, never the primitive API Float64 shortcut.
The PGlite control includes ordinary fractions and both overflow/underflow (22003) boundaries.

### Catalog default source identity

MCAT column4 field16 `defaultSource` distinguishes an expression from literal boolean,
number, string or JS Date (`datetime`). Its payload is already `defaultSql`; there is no second
wide literal copy. Native SQL-only TableInputs may omit the source discriminator; source
schema/API paths retain it. Canonical literal spellings and declaring types are validated;
unknown source kinds, malformed literals or source metadata on absent/generated/identity
SQL defaults are corruption. Signed-zero number defaults use a quoted cast input to retain
FLOAT8's sign. Default replacement/removal and counter adoption clear old source metadata.
`catalog-default-source`, `catalog-default-counter` and the independent field16/corruption
suite compare shipped metadata and no-op migration behavior across ordinary WAL/checkpoint
reopen, including NUMERIC numbers versus strings and literal-looking SQL expressions.
Field framing and minimum reader/writer policy remain the separate pending proposal.

Catalog source metadata uses captured Date intrinsics for caller-supplied defaults and frozen
backfills. Column family4 field17 retains an integer API backfill's negative zero for
introspection/migration; physical missing/row integer values remain SQL zero. The flag is
required-understanding when present and valid only beside a non-NULL integer missing zero.

MCAT/MCHG default decoding is writable and requires every field to be understood. Explicit
read-only inspection tolerates unknown optional fields, retains no opaque payload, and cannot
initialize a writable Catalog or encoder. Known semantic fields are required whenever present;
requiredFeatures is centrally registered, sorted/unique and coherent with nonempty sections.
Separate pre-fence root minimum-reader/minimum-writer admission belongs to B2, not this codec.

The ordinary owner installs the bounded native controller for qualified row triggers, explicit
ON UPDATE modes, ON DELETE SET DEFAULT and informational rekeys. It preserves original-target
follow, PostgreSQL RI/user-name order and statement atomicity. RETURNING/conflict/MERGE,
volatile/FTS/init-plan inputs, auto-increment/index domains without native preflight and growing/
structural or parameterized row-rule workspaces still refuse with0A000. Raw executor calls
retain their typed guard rather than bypassing the owner controller. FOR EACH STATEMENT and
transaction control in bodies remain syntax refusals. No public/default engine switch is made.
