/**
 * `minnow/must-use`: a call to a method whose declaration carries the JSDoc tag `@mustUse` may
 * not discard its result. Capacity-returning appends (rows taken, "ok"/"full"/"denied") report
 * a partial or refused write only through that result; dropping it once stored an empty value
 * for a window row whose append did not fit, with no error.
 */
import { ESLintUtils } from "@typescript-eslint/utils";
import ts from "typescript";

const create = ESLintUtils.RuleCreator(() => "https://github.com/ericwilhite/minnow");

const tagged = (declaration) =>
  ts.getJSDocTags(declaration).some((tag) => tag.tagName.text === "mustUse");

/**
 * Whether `declaration` or a member it implements or overrides carries `@mustUse`: a concrete
 * `Pool.allocate` inherits the tag of `ByteCharge.allocate`.
 */
function taggedOrInherited(checker, declaration, seen = new Set()) {
  if (declaration === undefined || seen.has(declaration)) return false;
  seen.add(declaration);
  if (tagged(declaration)) return true;
  const owner = declaration.parent;
  const name = declaration.name?.getText?.();
  if (name === undefined || owner === undefined) return false;
  if (!ts.isClassLike(owner) && !ts.isInterfaceDeclaration(owner)) return false;
  for (const clause of owner.heritageClauses ?? [])
    for (const base of clause.types) {
      const member = checker.getTypeAtLocation(base).getProperty(name);
      for (const inherited of member?.getDeclarations() ?? [])
        if (taggedOrInherited(checker, inherited, seen)) return true;
    }
  return false;
}

function mustUse(checker, call) {
  const signature = checker.getResolvedSignature(call);
  return taggedOrInherited(checker, signature?.getDeclaration());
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
          // Every operand but the last is discarded on its own (see SequenceExpression below).
          check(node.expressions[node.expressions.length - 1]);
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
        // A named handler (`.then(checkCount)`) takes the value; so does a callback with a
        // parameter, unless it only hands that parameter on (`.then((n) => n)`).
        const forwards = (fn) =>
          fn.params[0]?.type === "Identifier" &&
          returnsOf(fn).some((v) => v.type === "Identifier" && v.name === fn.params[0].name);
        const consumed =
          name === "then" &&
          onFulfilled !== undefined &&
          (isFunction(onFulfilled)
            ? onFulfilled.params.length > 0 && !forwards(onFulfilled)
            : onFulfilled.type !== "Literal" && onFulfilled.type !== "SpreadElement");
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
      // `(store.append(1), 0)`: the leading operands are discarded however the result is used.
      SequenceExpression: (node) => {
        for (const part of node.expressions.slice(0, -1)) check(part);
      },
      ArrowFunctionExpression: voidCallback,
      FunctionExpression: voidCallback,
    };
  },
});

export default { rules: { "must-use": mustUseRule } };
