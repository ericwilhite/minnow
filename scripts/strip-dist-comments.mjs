// @ts-check
/**
 * Strips comments from a package's shipped JavaScript before it is packed. The sources keep
 * their doc comments, and so do the declaration files (an editor reads those); only `dist/**.js`
 * is rewritten and whitespace is compacted. Text outside ASCII is spelled in ASCII
 * (`spellInAscii`): that alone changes application bundles. Runs as the package's `prepack`
 * hook, so `npm pack` and `npm publish` ship the trimmed files whichever command built them.
 *
 * Usage: node scripts/strip-dist-comments.mjs <dist directory>
 */
import { readdirSync, readFileSync, statSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { transformSync } from "esbuild";
import ts from "typescript";

/** @param {string} directory @returns {string[]} */
function javascriptFiles(directory) {
  /** @type {string[]} */
  const files = [];
  for (const entry of readdirSync(directory)) {
    const path = join(directory, entry);
    if (statSync(path).isDirectory()) files.push(...javascriptFiles(path));
    else if (entry.endsWith(".js")) files.push(path);
  }
  return files;
}

/**
 * Writes `"1 \u2026 9"` as `` `1 ${String.fromCodePoint(8230)} 9` ``. A browser keeps the text of a
 * script with one byte for each character only if no character is above U+00FF. A single one in an
 * app's bundle doubles that memory, by about 5 MB for the engine, and makes each start slower. An
 * escape such as `\u2026` does not help: minifiers turn it into the character. Characters up to
 * U+00FF would do no harm, but ASCII is simpler to check. Names of properties and modules, and what
 * a tag function reads, stay as they are.
 * @type {ts.TransformerFactory<ts.SourceFile>}
 */
const spellInAscii = (context) => {
  const { factory } = context;
  /** @param {string} text the characters that a `String.fromCodePoint()` call returns */
  const spelled = (text) =>
    factory.createCallExpression(
      factory.createPropertyAccessExpression(factory.createIdentifier("String"), "fromCodePoint"),
      undefined,
      [...text].map((char) => factory.createNumericLiteral(char.codePointAt(0) ?? 0)),
    );
  /**
   * @param {string} head the text before the first of `rest`
   * @param {readonly { expression: ts.Expression; text: string }[]} rest each with the text after it
   */
  const template = (head, rest) => {
    /** @type {{ expression: ts.Expression; text: string }[]} */
    const spans = [];
    /** @param {string} text returns its start and adds the rest to `spans` */
    const split = (text) => {
      const [start = "", ...parts] = text.split(/([^\0-\x7f]+)/u);
      for (let i = 0; i < parts.length; i += 2)
        spans.push({ expression: spelled(parts[i] ?? ""), text: parts[i + 1] ?? "" });
      return start;
    };
    const start = split(head);
    for (const { expression, text } of rest) {
      const span = { expression, text: "" };
      spans.push(span);
      span.text = split(text);
    }
    const [only] = spans;
    if (start === "" && spans.length === 1 && only?.text === "" && rest.length === 0)
      return only.expression;
    return factory.createTemplateExpression(
      factory.createTemplateHead(start),
      spans.map(({ expression, text }, i) =>
        factory.createTemplateSpan(
          expression,
          i === spans.length - 1
            ? factory.createTemplateTail(text)
            : factory.createTemplateMiddle(text),
        ),
      ),
    );
  };
  /** @param {ts.Node} node @returns {ts.Node} */
  const visit = (node) => {
    if (ts.isTaggedTemplateExpression(node) || ts.isImportDeclaration(node)) return node;
    if (ts.isStringLiteralLike(node)) {
      const { parent } = node;
      const isValue =
        !ts.isExportDeclaration(parent) &&
        !ts.isExpressionStatement(parent) &&
        !(ts.isCallExpression(parent) && parent.expression.kind === ts.SyntaxKind.ImportKeyword) &&
        !("name" in parent && parent.name === node) &&
        !("propertyName" in parent && parent.propertyName === node);
      return isValue && /[^\0-\x7f]/u.test(node.text) ? template(node.text, []) : node;
    }
    const visited = ts.visitEachChild(node, visit, context);
    if (!ts.isTemplateExpression(visited)) return visited;
    const { head, templateSpans } = visited;
    if (
      ![head, ...templateSpans.map(({ literal }) => literal)].some((part) =>
        /[^\0-\x7f]/u.test(part.text),
      )
    )
      return visited;
    return template(
      head.text,
      templateSpans.map(({ expression, literal }) => ({ expression, text: literal.text })),
    );
  };
  return (source) => ts.visitEachChild(source, visit, context);
};

/**
 * Comments and whitespace are removed: no syntax lowering or identifier renaming, so the
 * module keeps its shape and stack traces keep their names. TypeScript drops every comment
 * (esbuild keeps the ones inside object literals and argument lists); esbuild then reprints the
 * result compactly, since TypeScript's output is wider than the original.
 * @param {string} source @returns {string}
 */
export function stripComments(source) {
  const uncommented = ts.transpileModule(source, {
    compilerOptions: {
      target: ts.ScriptTarget.ESNext,
      module: ts.ModuleKind.ESNext,
      removeComments: true,
    },
    transformers: { before: [spellInAscii] },
  }).outputText;
  return transformSync(uncommented, {
    format: "esm",
    target: "esnext",
    legalComments: "none",
    minifyWhitespace: true,
  }).code;
}

const directory = process.argv[2];
if (directory !== undefined && import.meta.url === `file://${process.argv[1] ?? ""}`) {
  let before = 0;
  let after = 0;
  for (const file of javascriptFiles(directory)) {
    const source = readFileSync(file, "utf8");
    const stripped = stripComments(source);
    before += Buffer.byteLength(source);
    after += Buffer.byteLength(stripped);
    if (stripped !== source) writeFileSync(file, stripped);
  }
  // stderr: `npm pack --json` owns stdout.
  console.error(
    `strip-dist-comments: ${directory} ${String(before)} -> ${String(after)} bytes of JavaScript`,
  );
}
