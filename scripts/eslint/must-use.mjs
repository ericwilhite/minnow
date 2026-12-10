/**
 * `minnow/must-use`: a call to a method whose declaration carries the JSDoc tag `@mustUse` may
 * not discard its result. Capacity-returning appends (rows taken, "ok"/"full"/"denied") report
 * a partial or refused write only through that result; dropping it once stored an empty value
 * for a window row whose append did not fit, with no error.
 */
import { ESLintUtils } from "@typescript-eslint/utils";
import ts from "typescript";

const create = ESLintUtils.RuleCreator(() => "https://github.com/ericwilhite/minnow");

function mustUse(checker, call) {
  const signature = checker.getResolvedSignature(call);
  const declaration = signature?.getDeclaration();
  if (declaration === undefined) return false;
  return ts.getJSDocTags(declaration).some((tag) => tag.tagName.text === "mustUse");
}

function isFunction(node) {
  return node?.type === "ArrowFunctionExpression" || node?.type === "FunctionExpression";
}

/** The values a function returns: its expression body, or each `return` of its own block. */
function returnsOf(fn) {
  if (fn.body.type !== "BlockStatement") return [fn.body];
  const values = [];
  const visit = (node) => {
    if (node === null || typeof node !== "object") return;
    if (Array.isArray(node)) return node.forEach(visit);
    // A nested function's returns are its own.
    if (node !== fn.body && /Function/.test(node.type ?? "")) return;
    if (node.type === "ReturnStatement" && node.argument !== null) values.push(node.argument);
    for (const [key, value] of Object.entries(node)) if (key !== "parent") visit(value);
  };
  visit(fn.body);
  return values;
}

export const mustUseRule = create({
  name: "must-use",
  meta: {
    type: "problem",
    docs: { description: "Disallow discarding the result of a `@mustUse` method." },
    messages: {
      discarded:
        "The result of `{{name}}` reports how much it wrote; a discarded result can silently drop data. Check it, or loop until the write completes.",
    },
    schema: [],
  },
  defaultOptions: [],
  create(context) {
    const services = ESLintUtils.getParserServices(context);
    const checker = services.program.getTypeChecker();
    /** Reports every `@mustUse` call whose value `expression`, being discarded, discards. */
    const check = (expression) => {
      const node = expression;
      switch (node.type) {
        case "UnaryExpression":
          if (node.operator === "void") check(node.argument);
          return;
        case "SequenceExpression":
          for (const part of node.expressions) check(part);
          return;
        case "AwaitExpression":
        case "ChainExpression":
        case "TSAsExpression":
        case "TSNonNullExpression":
        case "TSSatisfiesExpression":
          check(node.argument ?? node.expression);
          return;
        case "ConditionalExpression":
          check(node.consequent);
          check(node.alternate);
          return;
        case "YieldExpression":
          // `yield* job()` is the job's result; a plain `yield`'s value is what the caller sends.
          if (node.delegate) check(node.argument);
          return;
        case "LogicalExpression":
          // `ok && store.append(…)`: the right side's value is the expression's, discarded.
          check(node.right);
          return;
        case "CallExpression":
          break;
        default:
          return;
      }
      const callee = node.callee;
      const name =
        callee.type === "MemberExpression" && callee.property.type === "Identifier"
          ? callee.property.name
          : "call";
      // A discarded promise chain discards its final value: what its callbacks return, and the
      // receiver's value unless an onFulfilled callback takes it as a parameter.
      if (["then", "catch", "finally"].includes(name) && callee.type === "MemberExpression") {
        const [onFulfilled] = node.arguments;
        const consumed =
          name === "then" && isFunction(onFulfilled) && onFulfilled.params.length > 0;
        if (!consumed) check(callee.object);
        for (const argument of node.arguments)
          if (isFunction(argument)) for (const value of returnsOf(argument)) check(value);
      }
      const call = services.esTreeNodeToTSNodeMap.get(node);
      if (!mustUse(checker, call)) return;
      context.report({ node, messageId: "discarded", data: { name } });
    };
    // A callback whose contextual return type is void (forEach, a listener) discards what it
    // returns: `() => store.append(…)` and `() => { return store.append(…); }` alike.
    const voidCallback = (node) => {
      const fn = services.esTreeNodeToTSNodeMap.get(node);
      const type = checker.getContextualType(fn);
      const returns = type?.getCallSignatures().map((s) => s.getReturnType()) ?? [];
      if (returns.length > 0 && returns.every((t) => t.flags & ts.TypeFlags.Void))
        for (const value of returnsOf(node)) check(value);
    };
    return {
      ExpressionStatement: (node) => check(node.expression),
      ArrowFunctionExpression: voidCallback,
      FunctionExpression: voidCallback,
    };
  },
});

export default { rules: { "must-use": mustUseRule } };
