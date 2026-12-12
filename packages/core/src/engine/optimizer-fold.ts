import { copyJsonCall } from "./json-call-sources.js";
import {
  datetimeTypeKind,
  integerQuotient,
  isScalarFunctionName,
  scalarFunctionValue,
  volatileScalarFunctionNames,
  type BinaryOperator,
  type CompiledQuery,
  type Expression,
  type QueryValue,
} from "./query.js";
import {
  computedNumber,
  concatenatedSqlValue,
  intervalDomainParts,
  isDateDomainValue,
  isSqlDomainValue,
} from "./sql-domains.js";
import { datetimeArithmeticValue } from "./sql-datetime-arithmetic.js";
import { simpleScalarFunctionMeta } from "./sql-function-meta.js";

/**
 * 0.x compile-time constant folding. Kept in its own module so the 1.0 native optimizer path
 * (`optimizeNativePlan`) does not pull in 0.x scalar evaluators or domain codecs.
 */
export function foldBlockConstants(block: CompiledQuery): void {
  for (const item of block.select) item.expression = foldExpression(item.expression);
  block.groupBy = block.groupBy.map(foldExpression);
  for (const predicate of [...block.predicates, ...block.having]) {
    predicate.left = foldExpression(predicate.left);
    predicate.right = foldExpression(predicate.right);
  }
  for (const order of block.orderBy) order.expression = foldExpression(order.expression);
}

/**
 * The literal flags of a constant folded to a Date: always a typed timestamp, and `zoned` unless
 * the expression it came from is a timestamp without time zone, so its text keeps its type.
 */
function foldedTimestampFlags(expression: Expression): { timestamp: true; zoned?: true } {
  return datetimeTypeKind(expression) === "local"
    ? { timestamp: true }
    : { timestamp: true, zoned: true };
}

function foldExpression(expression: Expression): Expression {
  if (expression.kind === "binary") {
    const left = foldExpression(expression.left);
    const right = foldExpression(expression.right);
    if (left.kind === "literal" && right.kind === "literal") {
      const folded = foldBinary(
        expression.operator,
        left.value,
        right.value,
        expression.integer === true,
      );
      if (folded !== undefined) {
        const domain =
          left.sqlDomain?.kind === "numeric" || right.sqlDomain?.kind === "numeric"
            ? ({ kind: "numeric" } as const)
            : isDateDomainValue(folded)
              ? ({ kind: "date" } as const)
              : intervalDomainParts(folded) !== undefined
                ? ({ kind: "interval" } as const)
                : undefined;
        return {
          kind: "literal",
          value: folded,
          ...(isSqlDomainValue(folded) ? { internalSqlValue: true as const } : {}),
          ...(domain === undefined ? {} : { sqlDomain: domain }),
          ...(left.decimal === true || right.decimal === true ? { decimal: true as const } : {}),
          // Compile-time folding never sees a placeholder, so a Date here is a typed timestamp.
          ...(folded instanceof Date ? foldedTimestampFlags({ ...expression, left, right }) : {}),
        };
      }
    }
    return { ...expression, left, right };
  }
  if (expression.kind === "call") {
    const foldedArguments = expression.arguments.map(foldExpression);
    const literalValues = foldedArguments.flatMap((argument) =>
      argument.kind === "literal" ? [argument.value] : [],
    );
    if (
      expression.name !== "COALESCE" &&
      !volatileScalarFunctionNames.has(expression.name) &&
      isScalarFunctionName(expression.name) &&
      literalValues.length === foldedArguments.length
    ) {
      try {
        const folded = scalarFunctionValue(
          expression.name,
          literalValues,
          expression.argumentDisplayScales,
        );
        if (
          folded === null ||
          typeof folded === "string" ||
          typeof folded === "boolean" ||
          folded instanceof Date ||
          (typeof folded === "number" && Number.isFinite(folded))
        ) {
          const target = foldedArguments[1];
          const targetWord =
            expression.name === "CAST" &&
            target?.kind === "literal" &&
            typeof target.value === "string"
              ? target.value
              : undefined;
          const first = literalValues[0];
          const sqlDomain =
            expression.name === "ARRAY"
              ? {
                  kind: "array" as const,
                  element:
                    typeof first === "number"
                      ? "DOUBLE"
                      : typeof first === "boolean"
                        ? "BOOLEAN"
                        : first instanceof Date
                          ? "TIMESTAMP"
                          : "TEXT",
                }
              : targetWord === "numeric" || targetWord?.startsWith("numeric:") === true
                ? (() => {
                    const [, precisionWord = "", scaleWord = ""] = targetWord.split(":");
                    return {
                      kind: "numeric" as const,
                      ...(precisionWord === "" ? {} : { precision: Number(precisionWord) }),
                      ...(scaleWord === "" ? {} : { scale: Number(scaleWord) }),
                    };
                  })()
                : targetWord === "json" ||
                    targetWord === "jsonb" ||
                    targetWord === "uuid" ||
                    targetWord === "date" ||
                    targetWord === "time" ||
                    targetWord === "interval"
                  ? ({ kind: targetWord } as const)
                  : expression.name === "JSON_QUERY" ||
                      expression.name === "JSON_OBJECT" ||
                      expression.name === "JSON_ARRAY" ||
                      expression.name === "TO_JSON" ||
                      expression.name === "MINNOW_JSON_GET"
                    ? ({ kind: "json" } as const)
                    : simpleScalarFunctionMeta.get(expression.name)?.returns === "date"
                      ? ({ kind: "date" } as const)
                      : simpleScalarFunctionMeta.get(expression.name)?.returns === "interval"
                        ? ({ kind: "interval" } as const)
                        : undefined;
          // A constant cast to DOUBLE PRECISION, REAL, or NUMERIC keeps that type once folded:
          // `qty / CAST(2 AS DOUBLE PRECISION)` divides exactly, never as integer `/`.
          const fractional =
            typeof folded === "number" &&
            (targetWord === "number" ||
              targetWord === "numeric" ||
              targetWord?.startsWith("numeric:") === true);
          return {
            kind: "literal",
            value: folded,
            ...(isSqlDomainValue(folded) ? { internalSqlValue: true as const } : {}),
            ...(sqlDomain === undefined ? {} : { sqlDomain }),
            ...(fractional ? { decimal: true as const } : {}),
            ...(folded instanceof Date
              ? foldedTimestampFlags({ ...expression, arguments: foldedArguments })
              : {}),
          };
        }
      } catch {
        // A function that rejects its constant arguments folds nowhere; execution reports it.
      }
    }
    const rewritten = { ...expression, arguments: foldedArguments };
    copyJsonCall(expression, rewritten);
    return rewritten;
  }
  if (expression.kind === "list") {
    return { ...expression, items: expression.items.map(foldExpression) };
  }
  if (expression.kind === "window") {
    return {
      ...expression,
      partitionBy: expression.partitionBy.map(foldExpression),
      orderBy: expression.orderBy.map((order) => ({
        ...order,
        expression: foldExpression(order.expression),
      })),
      ...(expression.argument === undefined
        ? {}
        : { argument: foldExpression(expression.argument) }),
    };
  }
  if (expression.kind === "condition" || expression.kind === "logical") {
    return {
      ...expression,
      left: foldExpression(expression.left),
      right: foldExpression(expression.right),
    };
  }
  if (expression.kind === "not") {
    return { ...expression, operand: foldExpression(expression.operand) };
  }
  if (expression.kind === "case") {
    const otherwise =
      expression.otherwise === undefined ? undefined : foldExpression(expression.otherwise);
    return {
      ...expression,
      branches: expression.branches.map((branch) => ({
        when: foldExpression(branch.when),
        then: foldExpression(branch.then),
      })),
      ...(otherwise === undefined ? {} : { otherwise }),
    };
  }
  return expression;
}

/** Folds only when the result stays a finite SQL value, preserving runtime semantics otherwise. */
function foldBinary(
  operator: BinaryOperator,
  leftValue: QueryValue,
  rightValue: QueryValue,
  integer = false,
): QueryValue | undefined {
  if (leftValue === null || rightValue === null) return null;
  if (operator === "||") {
    if (typeof leftValue === "string" && typeof rightValue === "string") {
      // Same helper the executors use, so folding cannot concatenate internal domain
      // encodings. A refused shape stays unfolded and raises the same error at execution.
      try {
        return concatenatedSqlValue(leftValue, rightValue);
      } catch {
        return undefined;
      }
    }
    return undefined;
  }
  if (typeof leftValue === "boolean" || typeof rightValue === "boolean") return undefined;
  if (
    leftValue instanceof Date ||
    rightValue instanceof Date ||
    isSqlDomainValue(leftValue) ||
    isSqlDomainValue(rightValue)
  ) {
    // Date and timestamp arithmetic folds through the executors' own helper; a shape it
    // refuses stays unfolded and raises the same error at execution.
    try {
      const temporal = datetimeArithmeticValue(operator, leftValue, rightValue);
      return temporal === undefined ? undefined : (temporal as QueryValue);
    } catch {
      return undefined;
    }
  }
  if (typeof leftValue === "string" || typeof rightValue === "string") return undefined;
  const left = leftValue;
  const right = rightValue;
  if ((operator === "/" || operator === "%") && right === 0) return null;
  if (operator === "/" && integer && typeof left === "number" && typeof right === "number") {
    return integerQuotient(left, right);
  }
  const result =
    operator === "+"
      ? left + right
      : operator === "-"
        ? left - right
        : operator === "*"
          ? left * right
          : operator === "%"
            ? computedNumber(left % right)
            : left / right;
  return Number.isFinite(result) ? result : undefined;
}
