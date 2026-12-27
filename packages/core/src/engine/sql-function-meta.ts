/** The number of arguments and the kind of result of the simple scalar functions. */
type SimpleScalarResult =
  "string" | "number" | "boolean" | "datetime" | "date" | "interval" | "argument";

interface SimpleScalarFunctionMeta {
  readonly minArgs: number;
  readonly maxArgs: number;
  /** The output type; "argument" carries the first argument's type through. */
  readonly returns: SimpleScalarResult;
  /** False for functions that read NULL arguments as data (CONCAT) instead of returning NULL. */
  readonly nullOnNull?: false;
}

export const simpleScalarFunctionMeta: ReadonlyMap<string, SimpleScalarFunctionMeta> = new Map<
  string,
  SimpleScalarFunctionMeta
>([
  [
    "CONCAT",
    { minArgs: 1, maxArgs: Number.POSITIVE_INFINITY, returns: "string", nullOnNull: false },
  ],
  [
    "CONCAT_WS",
    { minArgs: 2, maxArgs: Number.POSITIVE_INFINITY, returns: "string", nullOnNull: false },
  ],
  ["LEFT", { minArgs: 2, maxArgs: 2, returns: "string" }],
  ["RIGHT", { minArgs: 2, maxArgs: 2, returns: "string" }],
  ["REVERSE", { minArgs: 1, maxArgs: 1, returns: "string" }],
  ["REPEAT", { minArgs: 2, maxArgs: 2, returns: "string" }],
  ["INITCAP", { minArgs: 1, maxArgs: 1, returns: "string" }],
  ["SPLIT_PART", { minArgs: 3, maxArgs: 3, returns: "string" }],
  ["STRPOS", { minArgs: 2, maxArgs: 2, returns: "number" }],
  ["STARTS_WITH", { minArgs: 2, maxArgs: 2, returns: "boolean" }],
  ["TRANSLATE", { minArgs: 3, maxArgs: 3, returns: "string" }],
  ["ASCII", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["CHR", { minArgs: 1, maxArgs: 1, returns: "string" }],
  ["BTRIM", { minArgs: 1, maxArgs: 2, returns: "string" }],
  ["MD5", { minArgs: 1, maxArgs: 1, returns: "string" }],
  [
    "FORMAT",
    { minArgs: 1, maxArgs: Number.POSITIVE_INFINITY, returns: "string", nullOnNull: false },
  ],
  ["REGEXP_REPLACE", { minArgs: 3, maxArgs: 4, returns: "string" }],
  ["REGEXP_SUBSTR", { minArgs: 2, maxArgs: 3, returns: "string" }],
  [
    "NUM_NONNULLS",
    { minArgs: 1, maxArgs: Number.POSITIVE_INFINITY, returns: "number", nullOnNull: false },
  ],
  [
    "NUM_NULLS",
    { minArgs: 1, maxArgs: Number.POSITIVE_INFINITY, returns: "number", nullOnNull: false },
  ],
  ["GCD", { minArgs: 2, maxArgs: 2, returns: "number" }],
  ["LCM", { minArgs: 2, maxArgs: 2, returns: "number" }],
  ["TO_HEX", { minArgs: 1, maxArgs: 1, returns: "string" }],
  ["QUOTE_LITERAL", { minArgs: 1, maxArgs: 1, returns: "string" }],
  ["QUOTE_IDENT", { minArgs: 1, maxArgs: 1, returns: "string" }],
  ["MINNOW_LIKE_ESCAPE", { minArgs: 2, maxArgs: 2, returns: "string" }],
  ["MINNOW_REGEX_MATCH", { minArgs: 3, maxArgs: 3, returns: "boolean" }],
  ["EXP", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["LN", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["LOG", { minArgs: 1, maxArgs: 2, returns: "number" }],
  ["LOG10", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["SIGN", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["TRUNC", { minArgs: 1, maxArgs: 2, returns: "number" }],
  ["PI", { minArgs: 0, maxArgs: 0, returns: "number" }],
  ["MINNOW_TIMESTAMP_TEXT", { minArgs: 2, maxArgs: 2, returns: "string" }],
  ["CBRT", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["DIV", { minArgs: 2, maxArgs: 2, returns: "argument" }],
  ["WIDTH_BUCKET", { minArgs: 4, maxArgs: 4, returns: "number" }],
  ["SIN", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["COS", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["TAN", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["ASIN", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["ACOS", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["ATAN", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["ATAN2", { minArgs: 2, maxArgs: 2, returns: "number" }],
  ["DEGREES", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["RADIANS", { minArgs: 1, maxArgs: 1, returns: "number" }],
  ["TO_CHAR", { minArgs: 2, maxArgs: 2, returns: "string" }],
  ["MINNOW_TO_CHAR_LOCAL", { minArgs: 2, maxArgs: 2, returns: "string" }],
  ["TO_DATE", { minArgs: 2, maxArgs: 2, returns: "date" }],
  ["TO_TIMESTAMP", { minArgs: 1, maxArgs: 2, returns: "datetime" }],
  ["MAKE_DATE", { minArgs: 3, maxArgs: 3, returns: "date" }],
  ["MAKE_TIMESTAMP", { minArgs: 6, maxArgs: 6, returns: "datetime" }],
  /** `date_add(value, interval)` as written; a third argument names a time zone. */
  ["MINNOW_DATE_ADD", { minArgs: 2, maxArgs: 3, returns: "datetime" }],
  ["DATE_SUBTRACT", { minArgs: 2, maxArgs: 3, returns: "datetime" }],
  ["AGE", { minArgs: 2, maxArgs: 2, returns: "interval" }],
]);
