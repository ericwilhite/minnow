import { SqlCompileError } from "./errors.js";

/** A type modifier rejected by the SQL front end, with its PostgreSQL error code. */
export class SqlTypeModifierError extends SqlCompileError {
  constructor(
    message: string,
    offset: number,
    length: number,
    readonly sqlState: string,
  ) {
    super(message, offset, length);
  }
}

/** Rebuild-only DDL provenance, outside the published CompiledStatement union. */
const drops = new WeakMap<object, "type" | "sequence">();

// A syntactically valid type name can fail when resolved. Keep the error on its domain so
// lowering can skip it for no-op DDL and choose the outer target first for nested casts.
const invalidModifiers = new WeakMap<object, SqlTypeModifierError>();
export function rememberTypeModifierError(domain: object, error: SqlTypeModifierError): void {
  invalidModifiers.set(domain, error);
}
export function typeModifierError(domain: object | undefined): SqlTypeModifierError | undefined {
  return domain === undefined ? undefined : invalidModifiers.get(domain);
}

/** CAST targets are string literals in the AST and keep their payload through normalization. */
export function invalidNumericTarget(
  value: unknown,
): { sqlState: string; message: string } | undefined {
  if (typeof value === "string" && value.startsWith("numeric:!"))
    return { sqlState: value.slice(9, 14), message: value.slice(15) };
  return undefined;
}

/** PostgreSQL's underlying built-in pg_type names, rather than SQL parser aliases. */
const builtIns = new Set(
  "int2 int4 int8 float4 float8 numeric bool text varchar bpchar timestamp timestamptz date time interval json jsonb uuid bytea".split(
    " ",
  ),
);
export function builtInCatalogType(name: string): boolean {
  return builtIns.has(name);
}
export function rememberCatalogDrop(statement: object, kind: "type" | "sequence"): void {
  drops.set(statement, kind);
}
export function catalogDrop(statement: object): "type" | "sequence" | undefined {
  return drops.get(statement);
}

let catalogCapture = 0;
const declarations = new WeakMap<object, { sources?: readonly object[] }>();
const pendingTypeAnalysis = new WeakSet();

export function requireTypeAnalysis(query: object): void {
  pendingTypeAnalysis.add(query);
}
export function needsTypeAnalysis(query: object): boolean {
  return pendingTypeAnalysis.has(query);
}

/** View definitions retain pruned CTE sources for dependency recording. */
export function captureCatalogDeclarations<T>(compile: () => T): T {
  catalogCapture++;
  try {
    return compile();
  } finally {
    catalogCapture--;
  }
}
/** Clones share the same scope, which the parser fills after it knows the final refcounts. */
export function retainCatalogDeclarations(query: object): void {
  if (!declarations.has(query)) declarations.set(query, {});
}

/** An invalid CAST may need every declaration bound in order, even outside a definition. */
export function rememberCatalogDeclarations(
  query: object,
  create: () => readonly object[],
  needsAnalysis = false,
): void {
  if (catalogCapture === 0 && !needsAnalysis) return;
  const sources = create();
  if (sources.length || needsAnalysis) {
    const scope = declarations.get(query);
    if (scope === undefined) declarations.set(query, { sources });
    else scope.sources = sources;
  }
}
export function catalogDeclarations(query: object): readonly object[] | undefined {
  return declarations.get(query)?.sources;
}
export function copyCatalogDeclarations(source: object, target: object): void {
  if (needsTypeAnalysis(source)) requireTypeAnalysis(target);
  const scope = declarations.get(source);
  // A transparent projection can wrap a nested WITH that already has its own scope.
  if (scope !== undefined && !declarations.has(target)) declarations.set(target, scope);
}

/** Native-only identity mode, carried by the default object through column copies. */
const alwaysIdentities = new WeakSet();
export function rememberAlwaysIdentity(value: object): void {
  alwaysIdentities.add(value);
}
export function alwaysIdentity(value: object | undefined): boolean {
  return value !== undefined && alwaysIdentities.has(value);
}

/** Exact native clauses; the published compiled DTO keeps its shipped three-action shape. */
export type ReferentialSourceAction =
  "restrict" | "cascade" | "set null" | "no action" | "set default";
export interface ForeignKeyActionSource {
  readonly onDelete: ReferentialSourceAction;
  readonly onUpdate: ReferentialSourceAction | "follow";
}
const foreignKeys = new WeakMap<object, ForeignKeyActionSource>();
export function rememberForeignKeyActions(key: object, actions: ForeignKeyActionSource): void {
  foreignKeys.set(key, actions);
}
export function foreignKeyActions(key: object): ForeignKeyActionSource | undefined {
  return foreignKeys.get(key);
}

/** Rebuild-only MERGE DO NOTHING marker, outside the shipped MergeBranch union. */
const mergeNothingActions = new WeakSet();
export function rememberMergeNothingAction(action: object): void {
  mergeNothingActions.add(action);
}
export function isMergeNothingAction(action: object): boolean {
  return mergeNothingActions.has(action);
}

/** Rebuild-only IDENTITY sequence options text attached to autoincrement ColumnDefault objects. */
const identityOptionsTextMap = new WeakMap<object, string>();
export function rememberIdentityOptionsText(defaultValue: object, optionsText: string): void {
  identityOptionsTextMap.set(defaultValue, optionsText);
}
export function identityOptionsText(defaultValue: object | undefined): string | undefined {
  return defaultValue === undefined ? undefined : identityOptionsTextMap.get(defaultValue);
}
