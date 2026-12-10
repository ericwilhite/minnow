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
    const check = (expression) => {
      let node = expression;
      while (node.type === "UnaryExpression" && node.operator === "void") node = node.argument;
      if (node.type === "SequenceExpression") {
        for (const part of node.expressions.slice(0, -1)) check(part);
        node = node.expressions[node.expressions.length - 1];
      }
      if (node.type === "ChainExpression") node = node.expression;
      if (node.type !== "CallExpression") return;
      const call = services.esTreeNodeToTSNodeMap.get(node);
      if (!mustUse(checker, call)) return;
      const callee = node.callee;
      const name =
        callee.type === "MemberExpression" && callee.property.type === "Identifier"
          ? callee.property.name
          : "call";
      context.report({ node, messageId: "discarded", data: { name } });
    };
    return {
      ExpressionStatement: (node) => check(node.expression),
      // `() => store.append(…)` returned from a void-typed callback discards it as well.
      "ArrowFunctionExpression > CallExpression.body": (node) => {
        const fn = services.esTreeNodeToTSNodeMap.get(node.parent);
        const type = checker.getContextualType(fn);
        const returns = type?.getCallSignatures().map((s) => s.getReturnType()) ?? [];
        if (returns.length > 0 && returns.every((t) => t.flags & ts.TypeFlags.Void)) check(node);
      },
    };
  },
});

export default { rules: { "must-use": mustUseRule } };
