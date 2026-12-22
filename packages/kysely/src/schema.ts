import type { AnyTable, AnyView, SchemaDefinition } from "@minnowdb/core";
import type {
  BinaryOperator,
  CaseThenBuilder,
  ColumnDataType,
  ColumnType,
  ComparisonOperator,
  ComparisonOperatorExpression,
  ExtractTypeFromReferenceExpression,
  ExtractTypeFromStringReference,
  JSONOperatorWith$,
  JSONPathBuilder,
  KyselyTypeError,
  MatchedThenableMergeQueryBuilder,
  NotMatchedThenableMergeQueryBuilder,
  ReferenceExpression,
  SelectType,
  SqlBool,
  StringReference,
  ValueExpression,
  ValueExpressionOrList,
} from "kysely";
import type { MinnowResultDecoding } from "./driver.js";

type Simplify<T> = { [K in keyof T]: T[K] } & {};
type ColumnMetadata<TColumn> = TColumn extends {
  readonly "~types"?: infer TMetadata extends {
    readonly select: unknown;
    readonly input: unknown;
    readonly domain: unknown;
    readonly generated: boolean;
  };
}
  ? NonNullable<TMetadata>
  : never;

export type MinnowJsonValue =
  null | boolean | number | string | MinnowJsonValue[] | { [name: string]: MinnowJsonValue };

/**
 * The document shape a schema declared with `column.json<Shape>()`, read from the phantom
 * brand on the column's select value, or `never` when the column declared none. The `unknown`
 * guard keeps an unbranded plain string from reading as a declared shape.
 */
type DeclaredJsonShape<TSelect> =
  NonNullable<TSelect> extends { readonly __minnowJsonShape?: readonly [infer TShape] }
    ? unknown extends TShape
      ? never
      : TShape
    : never;

/**
 * What `eb.ref(column, "->")` traverses. A declared shape replaces the JSON-text brand so
 * `.key()` sees the document's members; every other value — hand-written interfaces, undeclared
 * Minnow columns, decoded documents — passes through to Kysely's own behavior.
 */
type MinnowJsonTraversalRoot<TValue> = [DeclaredJsonShape<TValue>] extends [never]
  ? TValue
  : DeclaredJsonShape<TValue> | Extract<TValue, null>;

type DecodedSelectValue<
  TColumn,
  TDecoding extends MinnowResultDecoding | undefined,
> = ColumnMetadata<TColumn>["domain"] extends "numeric"
  ? TDecoding extends { readonly numeric: "number" }
    ? number
    : ColumnMetadata<TColumn>["select"]
  : ColumnMetadata<TColumn>["domain"] extends "json" | "jsonb"
    ? TDecoding extends { readonly json: "parse" }
      ? [DeclaredJsonShape<ColumnMetadata<TColumn>["select"]>] extends [never]
        ? MinnowJsonValue
        : DeclaredJsonShape<ColumnMetadata<TColumn>["select"]>
      : ColumnMetadata<TColumn>["select"]
    : ColumnMetadata<TColumn>["select"] extends Date
      ? string
      : ColumnMetadata<TColumn>["select"];

type SelectValue<TColumn, TDecoding extends MinnowResultDecoding | undefined> = TColumn extends {
  readonly isNullable: infer TNullable;
}
  ? TNullable extends true
    ? DecodedSelectValue<TColumn, TDecoding> | null
    : DecodedSelectValue<TColumn, TDecoding>
  : never;

type InsertValue<TColumn> = TColumn extends {
  readonly isNullable: infer TNullable;
  readonly hasDefault: infer THasDefault;
}
  ? ColumnMetadata<TColumn>["generated"] extends true
    ? never
    : | ColumnMetadata<TColumn>["input"]
      | (TNullable extends true ? null | undefined : never)
      | (THasDefault extends true ? undefined : never)
  : never;

type UpdateValue<TColumn> = TColumn extends { readonly isNullable: infer TNullable }
  ? ColumnMetadata<TColumn>["generated"] extends true
    ? never
    : ColumnMetadata<TColumn>["input"] | (TNullable extends true ? null : never)
  : never;

/**
 * Kysely has select, insert, and update channels, but comparisons normally use the select type.
 * Minnow keeps the SQL parameter boundary alongside those channels so exact NUMERIC columns can
 * select as lossless strings while naturally accepting either strings or numbers in predicates.
 */
export type MinnowColumnType<
  TSelect,
  TInsert,
  TUpdate,
  TOperand,
  TDecoding extends MinnowResultDecoding | undefined = undefined,
  TInteger = boolean,
> = ColumnType<TSelect, TInsert, TUpdate> & {
  readonly __minnow_operand__: TOperand;
  readonly __minnow_result_decoding__?: TDecoding;
  readonly __minnow_integer__?: TInteger;
};

export type MinnowOperandType<DB, TB extends keyof DB, RE extends StringReference<DB, TB>> =
  ExtractTypeFromStringReference<DB, TB, RE> extends {
    readonly __minnow_operand__: infer TOperand;
  }
    ? TOperand
    : never;

type MinnowOperandExpression<
  DB,
  TB extends keyof DB,
  RE extends StringReference<DB, TB>,
> = ValueExpressionOrList<DB, TB, MinnowOperandType<DB, TB, RE> | null>;

/** One operand where a list is not accepted: BETWEEN bounds. */
type MinnowOperandValue<
  DB,
  TB extends keyof DB,
  RE extends StringReference<DB, TB>,
> = ValueExpression<DB, TB, MinnowOperandType<DB, TB, RE>>;

type MinnowFilterObject<DB, TB extends keyof DB> = {
  [RE in StringReference<DB, TB>]?: MinnowOperandExpression<DB, TB, RE>;
};

type DatabaseColumnType<DB> = {
  [T in keyof DB]: DB[T][keyof DB[T]];
}[keyof DB];

type HasMinnowColumns<DB> = [
  Extract<DatabaseColumnType<DB>, { readonly __minnow_operand__: unknown }>,
] extends [never]
  ? false
  : true;

/**
 * The decoding every schema-derived column carries. Read from the Minnow columns alone, so a DB
 * map that also holds hand-written tables (`Kysely<InferKyselyDatabase<...> & Extra>`) keeps
 * the decoding its schema-derived half was created with.
 */
type DatabaseResultDecoding<DB> = [
  Extract<DatabaseColumnType<DB>, { readonly __minnow_result_decoding__?: unknown }>,
] extends [never]
  ? undefined
  : Extract<DatabaseColumnType<DB>, { readonly __minnow_result_decoding__?: unknown }> extends {
        readonly __minnow_result_decoding__?: infer TDecoding;
      }
    ? TDecoding
    : undefined;

type DecodesJson<DB> = DatabaseResultDecoding<DB> extends { readonly json: "parse" } ? true : false;

/** Keep Kysely's portable union unless this DB contains schema-derived Minnow columns. */
type MinnowCountOutput<DB> = HasMinnowColumns<DB> extends true ? number : number | string | bigint;

type NonNullReferenceValue<DB, TB extends keyof DB, RE> = Exclude<
  ExtractTypeFromReferenceExpression<DB, TB, RE>,
  null
>;

/**
 * Whether a numeric argument is an integer. Integer and floating-point columns both select as
 * `number`, so only a schema-derived column can say; an expression or a hand-written column
 * answers `boolean`.
 */
type MinnowIntegerArgument<DB, TB extends keyof DB, RE> =
  RE extends StringReference<DB, TB>
    ? ExtractTypeFromStringReference<DB, TB, RE> extends {
        readonly __minnow_operand__: unknown;
        readonly __minnow_integer__?: infer TInteger;
      }
      ? [TInteger] extends [true | undefined]
        ? true
        : false
      : boolean
    : boolean;

/** SUM keeps integers and floats in their own family; SUM over NUMERIC is NUMERIC. */
type MinnowSumOutput<DB, TValue> = [TValue] extends [never]
  ? MinnowExactNumericOutput<DB> | number | bigint
  : TValue extends number
    ? number
    : TValue extends bigint
      ? DatabaseResultDecoding<DB> extends { readonly numeric: "number" }
        ? number
        : bigint
      : TValue extends string
        ? string
        : MinnowExactNumericOutput<DB> | number | bigint;

/** AVG is NUMERIC over SMALLINT, INTEGER, BIGINT and NUMERIC, and a float over a float. */
type MinnowAverageOutput<DB, TB extends keyof DB, RE, TValue> = [TValue] extends [never]
  ? MinnowExactNumericOutput<DB> | number
  : TValue extends number
    ? MinnowIntegerArgument<DB, TB, RE> extends infer TInteger
      ? TInteger extends true
        ? MinnowExactNumericOutput<DB>
        : number
      : never
    : TValue extends bigint | string
      ? MinnowExactNumericOutput<DB>
      : MinnowExactNumericOutput<DB> | number;

type MinnowNumericAggregateOutput<
  DB,
  TB extends keyof DB,
  RE,
  TPortable,
  TKind extends "sum" | "avg",
> =
  HasMinnowColumns<DB> extends true
    ? | (TKind extends "sum"
          ? MinnowSumOutput<DB, NonNullReferenceValue<DB, TB, RE>>
          : MinnowAverageOutput<DB, TB, RE, NonNullReferenceValue<DB, TB, RE>>)
      | null
    : TPortable;

export type MinnowFixedScalarFunction =
  | "round"
  | "date_trunc"
  | "date_add"
  | "upper"
  | "lower"
  | "length"
  | "abs"
  | "trim"
  | "ltrim"
  | "rtrim"
  | "substr"
  | "replace"
  | "instr"
  | "floor"
  | "ceil"
  | "mod"
  | "power"
  | "sqrt"
  | "extract"
  | "octet_length"
  | "lpad"
  | "rpad"
  | "overlay"
  | "current_date"
  | "current_timestamp"
  | "localtime"
  | "grouping"
  | "json_value"
  | "json_query"
  | "json_exists"
  | "json_object"
  | "json_array"
  | "array"
  | "nextval"
  | "currval"
  | "random"
  | "gen_random_uuid";

type MinnowFixedScalarFunctionSpelling =
  MinnowFixedScalarFunction | Uppercase<MinnowFixedScalarFunction>;

type MinnowArithmeticScalarFunction = "ROUND" | "ABS" | "FLOOR" | "CEIL" | "MOD" | "POWER" | "SQRT";

/** The arithmetic functions PostgreSQL also defines numeric-in, numeric-out; the engine keeps them exact. */
type MinnowExactNumericScalarFunction = "ROUND" | "ABS" | "FLOOR" | "CEIL" | "MOD";

/**
 * Whether one argument reference carries a Float64 or integer value. Exact NUMERIC columns cross
 * the SQL boundary as lossless strings, so typing a call over one `number` would promise a
 * result the engine never produces. The operand brand decides for schema-derived columns — the
 * select type turns `number` under result decoding, but the engine still sees the string
 * boundary — and the extracted value type decides for plain columns and expression arguments.
 */
type MinnowArithmeticReady<DB, TB extends keyof DB, RE> =
  RE extends StringReference<DB, TB>
    ? [MinnowOperandType<DB, TB, RE>] extends [never]
      ? [Exclude<ExtractTypeFromReferenceExpression<DB, TB, RE>, null>] extends [number | bigint]
        ? true
        : false
      : [Exclude<MinnowOperandType<DB, TB, RE>, null>] extends [number | bigint]
        ? true
        : false
    : [Exclude<ExtractTypeFromReferenceExpression<DB, TB, RE>, null>] extends [number | bigint]
      ? true
      : false;

/**
 * Whether any argument is a 64-bit integer (`bigint`): ABS and MOD keep the integer type, as in
 * PostgreSQL, so their result is a `bigint`; ROUND, FLOOR, CEIL, POWER and SQRT compute in
 * Float64 and return a number.
 */
type MinnowBigintArgument<DB, TB extends keyof DB, RE> =
  bigint extends Exclude<ExtractTypeFromReferenceExpression<DB, TB, RE>, null> ? true : false;

/** The arithmetic functions that keep an integer argument's type. */
type MinnowIntegerPreservingScalarFunction = "ABS" | "MOD";

/**
 * Whether one argument reference is a schema-derived exact NUMERIC column: its operand brand is
 * the only one that accepts both the lossless string and a number.
 */
type MinnowExactNumericReference<DB, TB extends keyof DB, RE> =
  RE extends StringReference<DB, TB>
    ? [MinnowOperandType<DB, TB, RE>] extends [never]
      ? false
      : string extends Exclude<MinnowOperandType<DB, TB, RE>, null>
        ? number extends Exclude<MinnowOperandType<DB, TB, RE>, null>
          ? true
          : false
        : false
    : false;

/** An exact NUMERIC result at the configured boundary: lossless string, or number under decoding. */
type MinnowExactNumericOutput<DB> =
  DatabaseResultDecoding<DB> extends {
    readonly numeric: "number";
  }
    ? number
    : string;

type MinnowFixedScalarBaseOutput<
  DB,
  TB extends keyof DB,
  TName extends MinnowFixedScalarFunctionSpelling,
  RE,
> =
  Uppercase<TName> extends MinnowArithmeticScalarFunction
    ? false extends MinnowArithmeticReady<DB, TB, RE>
      ? Uppercase<TName> extends MinnowExactNumericScalarFunction
        ? true extends MinnowExactNumericReference<DB, TB, RE>
          ? MinnowExactNumericOutput<DB>
          : KyselyTypeError<"This arithmetic function needs a float, integer, or exact NUMERIC column argument.">
        : KyselyTypeError<"POWER and SQRT need float or integer arguments; the engine computes them in Float64, so an exact NUMERIC column crossing the SQL boundary as a string is refused. CAST the column to double precision first, or aggregate it with fn.sum/fn.avg.">
      : Uppercase<TName> extends MinnowIntegerPreservingScalarFunction
        ? true extends MinnowBigintArgument<DB, TB, RE>
          ? bigint
          : number
        : number
    : Uppercase<TName> extends "NEXTVAL" | "CURRVAL"
      ? // Sequences are 64-bit: the engine returns every value as a `bigint`.
        bigint
      : Uppercase<TName> extends
            "LENGTH" | "INSTR" | "EXTRACT" | "OCTET_LENGTH" | "GROUPING" | "RANDOM"
        ? number
        : Uppercase<TName> extends "CURRENT_DATE" | "CURRENT_TIMESTAMP" | "DATE_TRUNC" | "DATE_ADD"
          ? string
          : Uppercase<TName> extends "JSON_EXISTS"
            ? SqlBool
            : Uppercase<TName> extends "JSON_QUERY" | "JSON_OBJECT" | "JSON_ARRAY"
              ? DecodesJson<DB> extends true
                ? MinnowJsonValue
                : string
              : string;

type MinnowAlwaysNonNullScalarFunction =
  | "CURRENT_DATE"
  | "CURRENT_TIMESTAMP"
  | "LOCALTIME"
  | "GROUPING"
  | "JSON_OBJECT"
  | "JSON_ARRAY"
  | "ARRAY"
  | "NEXTVAL"
  | "CURRVAL"
  | "RANDOM"
  | "GEN_RANDOM_UUID";

type MinnowAlwaysNullableScalarFunction = "JSON_VALUE" | "JSON_QUERY";

export type MinnowValueScalarFunction = "coalesce" | "nullif" | "greatest" | "least";

type MinnowValueScalarFunctionSpelling =
  MinnowValueScalarFunction | Uppercase<MinnowValueScalarFunction>;

type ReferenceValues<
  DB,
  TB extends keyof DB,
  TArgs extends readonly unknown[],
> = ExtractTypeFromReferenceExpression<DB, TB, TArgs[number]>;

type HasRequiredReferenceValue<
  DB,
  TB extends keyof DB,
  TArgs extends readonly unknown[],
> = TArgs extends readonly [infer THead, ...infer TTail]
  ? null extends ExtractTypeFromReferenceExpression<DB, TB, THead>
    ? HasRequiredReferenceValue<DB, TB, TTail>
    : true
  : false;

type MinnowValueScalarOutput<
  DB,
  TB extends keyof DB,
  TName extends MinnowValueScalarFunctionSpelling,
  TArgs extends readonly unknown[],
> =
  HasMinnowColumns<DB> extends true
    ? Uppercase<TName> extends "NULLIF"
      ? ExtractTypeFromReferenceExpression<DB, TB, TArgs[0]> | null
      : | Exclude<ReferenceValues<DB, TB, TArgs>, null>
        | (HasRequiredReferenceValue<DB, TB, TArgs> extends true ? never : null)
    : unknown;

type MinnowFixedScalarOutput<
  DB,
  TB extends keyof DB,
  TName extends MinnowFixedScalarFunctionSpelling,
  RE,
> =
  HasMinnowColumns<DB> extends true
    ? | MinnowFixedScalarBaseOutput<DB, TB, TName, RE>
      | (Uppercase<TName> extends MinnowAlwaysNullableScalarFunction
          ? null
          : Uppercase<TName> extends MinnowAlwaysNonNullScalarFunction
            ? never
            : null extends ExtractTypeFromReferenceExpression<DB, TB, RE>
              ? null
              : never)
    : unknown;

export type MinnowAggregateFunction =
  "count" | "sum" | "avg" | "min" | "max" | "json_arrayagg" | "string_agg";

type MinnowAggregateFunctionSpelling = MinnowAggregateFunction | Uppercase<MinnowAggregateFunction>;

type MinnowAggregateFunctionOutput<
  DB,
  TB extends keyof DB,
  TName extends MinnowAggregateFunctionSpelling,
  RE,
> =
  HasMinnowColumns<DB> extends true
    ? Uppercase<TName> extends "COUNT"
      ? number
      : Uppercase<TName> extends "SUM"
        ? MinnowNumericAggregateOutput<DB, TB, RE, never, "sum">
        : Uppercase<TName> extends "AVG"
          ? MinnowNumericAggregateOutput<DB, TB, RE, never, "avg">
          : Uppercase<TName> extends "MIN" | "MAX"
            ? ExtractTypeFromReferenceExpression<DB, TB, RE> | null
            : Uppercase<TName> extends "JSON_ARRAYAGG"
              ? (DecodesJson<DB> extends true ? MinnowJsonValue[] : string) | null
              : string | null
    : unknown;

type MinnowCastDataType =
  | "boolean"
  | "integer"
  | "smallint"
  | "bigint"
  | "real"
  | "double precision"
  | "text"
  | "varchar"
  | `varchar(${number})`
  | "char"
  | `char(${number})`
  | "numeric"
  | `numeric(${number}, ${number})`
  | "decimal"
  | `decimal(${number}, ${number})`
  | "date"
  | "datetime"
  | `datetime(${number})`
  | "timestamp"
  | `timestamp(${number})`
  | "timestamptz"
  | `timestamptz(${number})`
  | "time"
  | "uuid"
  | "json"
  | "jsonb";

type MinnowCastBaseOutput<TDataType extends MinnowCastDataType> = TDataType extends "boolean"
  ? boolean
  : TDataType extends "bigint"
    ? // 64-bit integers cross the SQL boundary as `bigint`, never a lossy number.
      bigint
    : TDataType extends "integer" | "smallint" | "real" | "double precision"
      ? number
      : TDataType extends "date"
        ? string
        : TDataType extends
              | "datetime"
              | `datetime(${number})`
              | "timestamp"
              | `timestamp(${number})`
              | "timestamptz"
              | `timestamptz(${number})`
          ? string
          : string;

type MinnowDecodedCastBaseOutput<DB, TDataType extends MinnowCastDataType> = TDataType extends
  "json" | "jsonb"
  ? DecodesJson<DB> extends true
    ? MinnowJsonValue
    : string
  : TDataType extends
        "numeric" | `numeric(${number}, ${number})` | "decimal" | `decimal(${number}, ${number})`
    ? DatabaseResultDecoding<DB> extends { readonly numeric: "number" }
      ? number
      : string
    : MinnowCastBaseOutput<TDataType>;

type MinnowCastOutput<DB, TB extends keyof DB, RE, TDataType extends MinnowCastDataType> =
  HasMinnowColumns<DB> extends true
    ? | MinnowDecodedCastBaseOutput<DB, TDataType>
      | (null extends ExtractTypeFromReferenceExpression<DB, TB, RE> ? null : never)
    : unknown;

/** One schema-declared table in Kysely's select/insert/update column format. */
export type InferKyselyTable<
  TTable extends AnyTable,
  TDecoding extends MinnowResultDecoding | undefined = undefined,
> = Simplify<{
  [K in keyof TTable["columns"]]: MinnowColumnType<
    SelectValue<TTable["columns"][K], TDecoding>,
    InsertValue<TTable["columns"][K]>,
    UpdateValue<TTable["columns"][K]>,
    UpdateValue<TTable["columns"][K]>,
    TDecoding,
    TTable["columns"][K]["integer"]
  >;
}>;

/** Views select normally, while their columns accept no insert or update value. */
export type InferKyselyView<
  TView extends AnyView,
  TDecoding extends MinnowResultDecoding | undefined = undefined,
> = Simplify<{
  [K in keyof TView["columns"]]: MinnowColumnType<
    SelectValue<TView["columns"][K], TDecoding>,
    never,
    never,
    UpdateValue<TView["columns"][K]>,
    TDecoding,
    TView["columns"][K]["integer"]
  >;
}>;

/**
 * Derives Kysely's complete `DB` map from a Minnow schema declaration. Defaults and nullable
 * columns become optional inserts, enum literals stay narrow, logical SQL domains keep their
 * boundary types, updating a primary key rekeys the row, and views are read-only.
 */
export type InferKyselyDatabase<
  TSchema extends SchemaDefinition<readonly AnyTable[]>,
  TDecoding extends MinnowResultDecoding | undefined = undefined,
> = Simplify<
  {
    [TTable in TSchema["tables"][number] as TTable["name"]]: InferKyselyTable<TTable, TDecoding>;
  } & {
    [TView in TSchema["views"][number] as TView["name"]]: InferKyselyView<TView, TDecoding>;
  }
>;

declare module "kysely" {
  interface FunctionModule<DB, TB extends keyof DB> {
    <
      TName extends MinnowValueScalarFunctionSpelling,
      TArgs extends readonly [ReferenceExpression<DB, TB>, ...Array<ReferenceExpression<DB, TB>>],
    >(
      name: TName,
      args: TArgs,
    ): ExpressionWrapper<DB, TB, MinnowValueScalarOutput<DB, TB, TName, TArgs>>;
    <
      TName extends MinnowFixedScalarFunctionSpelling,
      RE extends ReferenceExpression<DB, TB> = ReferenceExpression<DB, TB>,
    >(
      name: TName,
      args?: readonly RE[],
    ): ExpressionWrapper<DB, TB, MinnowFixedScalarOutput<DB, TB, TName, RE>>;
    agg<
      TName extends MinnowAggregateFunctionSpelling,
      RE extends ReferenceExpression<DB, TB> = ReferenceExpression<DB, TB>,
    >(
      name: TName,
      args?: readonly RE[],
    ): AggregateFunctionBuilder<DB, TB, MinnowAggregateFunctionOutput<DB, TB, TName, RE>>;
    avg<RE extends ReferenceExpression<DB, TB>>(
      expr: RE,
    ): AggregateFunctionBuilder<
      DB,
      TB,
      MinnowNumericAggregateOutput<DB, TB, RE, number | string, "avg">
    >;
    count(
      expr: ReferenceExpression<DB, TB>,
    ): AggregateFunctionBuilder<DB, TB, MinnowCountOutput<DB>>;
    countAll(table: TB): AggregateFunctionBuilder<DB, TB, MinnowCountOutput<DB>>;
    countAll(): AggregateFunctionBuilder<DB, TB, MinnowCountOutput<DB>>;
    max<RE extends ReferenceExpression<DB, TB>>(
      expr: RE,
    ): AggregateFunctionBuilder<
      DB,
      TB,
      HasMinnowColumns<DB> extends true
        ? ExtractTypeFromReferenceExpression<DB, TB, RE> | null
        : ExtractTypeFromReferenceExpression<DB, TB, RE, number | string | Date | bigint>
    >;
    min<RE extends ReferenceExpression<DB, TB>>(
      expr: RE,
    ): AggregateFunctionBuilder<
      DB,
      TB,
      HasMinnowColumns<DB> extends true
        ? ExtractTypeFromReferenceExpression<DB, TB, RE> | null
        : ExtractTypeFromReferenceExpression<DB, TB, RE, number | string | Date | bigint>
    >;
    sum<RE extends ReferenceExpression<DB, TB>>(
      expr: RE,
    ): AggregateFunctionBuilder<
      DB,
      TB,
      MinnowNumericAggregateOutput<DB, TB, RE, number | string | bigint, "sum">
    >;
  }

  interface SelectQueryBuilder<DB, TB extends keyof DB, O> {
    where<RE extends StringReference<DB, TB>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): SelectQueryBuilder<DB, TB, O>;
    having<RE extends StringReference<DB, TB>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): SelectQueryBuilder<DB, TB, O>;
  }

  interface UpdateQueryBuilder<DB, UT extends keyof DB, TB extends keyof DB, O> {
    where<RE extends StringReference<DB, TB>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): UpdateQueryBuilder<DB, UT, TB, O>;
  }

  interface DeleteQueryBuilder<DB, TB extends keyof DB, O> {
    where<RE extends StringReference<DB, TB>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): DeleteQueryBuilder<DB, TB, O>;
  }

  interface JoinBuilder<DB, TB extends keyof DB> {
    on<RE extends StringReference<DB, TB>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): JoinBuilder<DB, TB>;
  }

  interface OnConflictBuilder<DB, TB extends keyof DB> {
    where<RE extends StringReference<DB, TB>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): OnConflictBuilder<DB, TB>;
  }

  interface OnConflictUpdateBuilder<DB, TB extends keyof DB> {
    where<RE extends StringReference<DB, TB>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): OnConflictUpdateBuilder<DB, TB>;
  }

  interface ExpressionBuilder<DB, TB extends keyof DB> {
    /** JSON traversal rooted at the declared document shape when the schema carries one. */
    ref<RE extends StringReference<DB, TB>>(
      reference: RE,
      op: JSONOperatorWith$,
    ): JSONPathBuilder<MinnowJsonTraversalRoot<ExtractTypeFromReferenceExpression<DB, TB, RE>>>;
    <RE extends StringReference<DB, TB>, OP extends BinaryOperator>(
      lhs: RE,
      op: OP,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): ExpressionWrapper<
      DB,
      TB,
      OP extends ComparisonOperator
        ? SqlBool
        : SelectType<ExtractTypeFromStringReference<DB, TB, RE>>
    >;
    and(exprs: Readonly<MinnowFilterObject<DB, TB>>): ExpressionWrapper<DB, TB, SqlBool>;
    or(exprs: Readonly<MinnowFilterObject<DB, TB>>): ExpressionWrapper<DB, TB, SqlBool>;
    cast<RE extends ReferenceExpression<DB, TB>, TDataType extends MinnowCastDataType>(
      expr: RE,
      dataType: TDataType & ColumnDataType,
    ): ExpressionWrapper<DB, TB, MinnowCastOutput<DB, TB, RE, TDataType>>;
    between<RE extends StringReference<DB, TB>>(
      expr: RE,
      start: MinnowOperandValue<DB, TB, RE>,
      end: MinnowOperandValue<DB, TB, RE>,
    ): ExpressionWrapper<DB, TB, SqlBool>;
    betweenSymmetric<RE extends StringReference<DB, TB>>(
      expr: RE,
      start: MinnowOperandValue<DB, TB, RE>,
      end: MinnowOperandValue<DB, TB, RE>,
    ): ExpressionWrapper<DB, TB, SqlBool>;
  }

  interface AggregateFunctionBuilder<DB, TB extends keyof DB, O> {
    filterWhere<RE extends StringReference<DB, TB>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): AggregateFunctionBuilder<DB, TB, O>;
  }

  interface CaseBuilder<DB, TB extends keyof DB, W, O> {
    when<RE extends StringReference<DB, TB>>(
      lhs: unknown extends W
        ? RE
        : KyselyTypeError<"when(lhs, op, rhs) is not supported when using case(value)">,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): CaseThenBuilder<DB, TB, W, O>;
  }

  interface CaseWhenBuilder<DB, TB extends keyof DB, W, O> {
    when<RE extends StringReference<DB, TB>>(
      lhs: unknown extends W
        ? RE
        : KyselyTypeError<"when(lhs, op, rhs) is not supported when using case(value)">,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): CaseThenBuilder<DB, TB, W, O>;
  }

  interface WheneableMergeQueryBuilder<DB, TT extends keyof DB, ST extends keyof DB, O> {
    whenMatchedAnd<RE extends StringReference<DB, TT | ST>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TT | ST, RE>,
    ): MatchedThenableMergeQueryBuilder<DB, TT, ST, TT | ST, O>;
    whenNotMatchedAnd<RE extends StringReference<DB, ST>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, ST, RE>,
    ): NotMatchedThenableMergeQueryBuilder<DB, TT, ST, O>;
  }

  interface ExpressionWrapper<DB, TB extends keyof DB, T> {
    or<RE extends StringReference<DB, TB>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): T extends SqlBool
      ? OrWrapper<DB, TB, SqlBool>
      : import("kysely").KyselyTypeError<"or() method can only be called on boolean expressions">;
    and<RE extends StringReference<DB, TB>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): T extends SqlBool
      ? AndWrapper<DB, TB, SqlBool>
      : import("kysely").KyselyTypeError<"and() method can only be called on boolean expressions">;
  }

  interface OrWrapper<DB, TB extends keyof DB, T extends SqlBool> {
    or<RE extends StringReference<DB, TB>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): OrWrapper<DB, TB, T>;
  }

  interface AndWrapper<DB, TB extends keyof DB, T extends SqlBool> {
    and<RE extends StringReference<DB, TB>>(
      lhs: RE,
      op: ComparisonOperatorExpression,
      rhs: MinnowOperandExpression<DB, TB, RE>,
    ): AndWrapper<DB, TB, T>;
  }
}
