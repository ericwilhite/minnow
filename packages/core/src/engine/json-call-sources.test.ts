/** A JSON call keeps the name it was written with beside the plan, and in its identity. */
import { expect, it } from "vitest";
import { compileQuery, clonePlanTree, mapChildExpressions } from "./query.js";
import { jsonCallSource } from "./json-call-sources.js";
import { encodeQueryIdentity } from "./query-identity.js";
it("keeps the JSON function's name through cloning, annotations and identity", () => {
  const parsed = (name: string) =>
    compileQuery(`SELECT ${name}(TIMESTAMP '2000-01-01',NULL)`).select[0]?.expression;
  const build = parsed("json_build_array"),
    standard = parsed("json_array");
  expect(build?.kind).toBe("call");
  expect(standard?.kind).toBe("call");
  if (!build || !standard) throw new Error("Expected expressions");
  expect(jsonCallSource(build)).toBe("JSON_BUILD_ARRAY");
  expect(jsonCallSource(clonePlanTree(build))).toBe("JSON_BUILD_ARRAY");
  expect(jsonCallSource(mapChildExpressions(build, (x) => x))).toBe("JSON_BUILD_ARRAY");
  expect(JSON.stringify(build)).toBe(JSON.stringify(standard));
  expect(encodeQueryIdentity(build)).not.toBe(encodeQueryIdentity(standard));
});
