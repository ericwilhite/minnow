# AGENTS.md

## Principles

- Be clear and use simple language.
- Ask when uncertain.
- Prioritize correctness and speed/performance.
- Finish work completely. Leave no loose ends.
- Keep code, modules, and files clean and organized.

## Responses

- Format responses to be scanned: bullets, code snippets, short headers, bold labels.
- Lead with the outcome. Show real output instead of describing it.
- Avoid long paragraphs.

## Changes

- Test all changes before committing.
- Check for regressions.
- Do not commit broken or unverified work.
- The 1.0 rebuild starts a new stored-format chain. No production 0.x database exists to
  convert: next/ must refuse 0.x data without mutation, not upgrade it or open an empty store
  over it. The first released 1.0 next/ format is the first supported predecessor in that chain;
  unreleased next/ development formats are not supported predecessors.
- Every subsequent change to a supported stored format must preserve automatic upgrades on open/load.
  Require frozen fixtures from every supported older writer and tests that open them through
  the ordinary API, preserve their data, continue writing, and reopen with the current build.
  Test interruption/power loss and retry at every conversion publication step, corruption
  refusal, concurrent openers, and older-writer refusal after upgrade. Manual export/import
  is not an acceptable upgrade path for a supported version. A format bump without this
  regression coverage is unfinished. Existing 0.x compatibility tests remain for the 0.x engine;
  they do not imply a 0.x-to-1.0 converter.
- A fix in an area a generated suite owns (the interaction simulator, the live, index, FTS and
  compaction oracles, the SQLite/PGlite diffs, the fast-check properties) carries this evidence
  in its commit message:
  - **Law:** the rule and its authority — a docs page, PostgreSQL's behaviour, or the contract
    comment on the type. Engine output is evidence, never authority.
  - **RED:** the suite, extended if it could not see the defect, failing on the parent commit.
    A pinned example alone is not enough when the law needs a generator dimension.
  - **GREEN:** the same command passing after the fix.
  - **Mutant:** the defect, or a plausible wrong design, put back and rejected by the check for
    the intended reason, not by a timeout or setup error.
  - **Reach:** for a new generator dimension or state, a declared reach (`testing/reach.ts`) the
    committed seeds meet.
  - **Limits:** what the evidence does not cover.

  These do not count as a fix: changing the shadow model or an expectation to match new engine
  output without an authority, relaxing a comparison or skipping a case without saying so in the
  commit, and lowering a run count, step count, or seed list. Every fast-check property takes its
  seed from `seedsFor` (`seeds.test.ts` enforces it), so a failure replays with `MINNOW_SEED`.

## Traps

Facts about this repository that are easy to get wrong:

- **Always use `pnpm` (never `npm` / `npx`) for workspace installs, scripts, and tooling.** The
  workspace is managed by `pnpm` (`pnpm-workspace.yaml`, `pnpm-lock.yaml`, `packageManager` in
  `package.json`). Use `pnpm install`, `pnpm run ...`, and `pnpm exec ...`.
- **Pushing runs `pnpm run check:fast` (and auto-escalates for releases or `main`).** `.githooks/pre-push` (installed by `pnpm run prepare`,
  via `core.hooksPath`) runs the static checks (including `version:check` and `api:check:built`) and only the unit tests your diff can affect, in a
  few minutes; a `next/` engine change reaches most of the suite and takes longer. Pushing a branch with a version/release change automatically escalates to full static parity (`pnpm run check:fast -- --full-static`) plus `pnpm run release:preflight -- --built --skip-consumer`, and pushing directly to `main` runs `pnpm run check`. It checks the
  **working tree**, not the pushed commits: with several sessions sharing this tree, a red gate
  may come from another session's in-flight edits, not yours. `MINNOW_PRE_PUSH=full git push`
  runs the whole `pnpm run check` instead. Escape hatch: `git push --no-verify`, only when you know
  why the gate is red. In CI, every pull request runs the full whole-repo static suite (matching `main`) plus affected unit tests and targeted companion-package coverage / site browser / consumer checks when relevant; release PRs and CI/dependency/test-infra PRs (and `merge_group` candidates when Merge Queue is enabled) automatically escalate to the full `main` gate (plus release preflight and Linux SQL/simulator/Chromium/Firefox conformance for release PRs) before merge, and a push to `main` with unpublished versions runs the exhaustive 3-browser release conformance in parallel inside `CI` (with macOS WebKit capped at `max-parallel: 2`) so `release.yml` only verifies those CI jobs and publishes from source via OIDC; `gh workflow run CI --ref <branch>` runs the whole gate on any branch.
- **`scripts/` is type-checked by its own project, not `tsc -b`.** `scripts/tsconfig.json`
  (noEmit) covers `scripts/**` and the root vitest/playwright configs, and `pnpm run typecheck`
  runs it — plus `packages/core/browser` and `packages/core/browser-tests` — after the package
  build, because scripts import the built declarations in `packages/*/dist`. Running
  `tsc --noEmit -p scripts` before `tsc -b` fails on missing dists. ESLint still runs `scripts/`
  without type-aware rules, and `scripts/consumer-smoke/fixture` is deliberately excluded: the
  smoke test compiles it against the packed tarballs.
- **The SQL feature matrix has exact browser populations.** When changing
  `packages/core/sql-feature-matrix.json`, update the counts in
  `packages/core/browser-tests/sql-differential.spec.ts`. Supported entries that differ from
  PostgreSQL also need an independently authored `packages/core/browser/sql-feature-probes.ts`
  probe. Before reporting, run
  `pnpm run test:browser:library packages/core/browser-tests/sql-differential.spec.ts --project chromium`.
  Put the spec before `--project`: Playwright accepts several project names and otherwise treats
  the trailing spec as another project. The fast population test does not replace the browser run.
- **Root `tsconfig.json` validates zero files.** It is `"files": []` plus project references.
  `tsc --noEmit -p tsconfig.json` proves nothing; use `pnpm run typecheck`.
- **`apps/site/public/versions.json` is a hand-maintained input**, not a generated file, even
  though almost everything else in `public/` is generated and gitignored. `scripts/version.mts`
  reads it as the source of truth; change it only through `pnpm run version:set`.

## Documentation

- Update public documentation for every relevant change.
- Write public documentation in clear, simple language. This includes the README.
- The docs site (`apps/site`) is the single source of truth for all user documentation: guides,
  API reference, and the SQL feature matrix page. Do not create parallel docs directories.
- Every published package version must appear in `apps/site/content/docs/changelog.mdx`, with its
  migration and stored-format impact. `pnpm run version:check` enforces the version entries.
- `/benchmarks` runs live in the visitor's browser. The home page compares two dataset sizes.
  Published times average three runs per size and database. A local run times each query
  once after warm-up at 50,000 or 500,000 rows. PGlite is opt-in because of memory use.
  Query rankings use the sum of the three 500k timings. A small local run keeps the recorded
  order. Memory uses the 500k peak increase and bundle size uses gzip bytes. Rank every
  database on each tab before taking the top four. If Minnow falls outside the visible
  rows, it takes the last slot for comparison. Tabs share the row count. See less
  removes one row down to two. See more shows all six and preselects raw IndexedDB for
  the next local run.
  `pnpm run benchmark:sizes` refreshes the compressed bundle sizes. To refresh the query and memory measurements in
  `apps/site/components/home/recorded.json`, run `pnpm run site:build`, serve the export
  with `pnpm exec node apps/site/tests/serve-dist.mjs 4186`
  and run `pnpm exec node apps/site/scripts/capture-home-benchmark.mjs http://127.0.0.1:4186/`.
  Rebuild to include the new results.
- The console on the home page is the runnable example. `apps/site/lib/dataset` declares a
  retailer's schema with the core DSL and generates its data in the browser; the docs query it,
  so prose examples should use that schema and a reader can paste them straight in. There is no
  separate playground page — `/#console` is the link.
- The console has two tabs over one database. SQL is the shipped devtools panel; TypeScript is a
  Monaco editor running the real language service against the `.d.ts` files in `packages/*/dist`,
  collected by `apps/site/scripts/generate-playground-types.mjs`. Both are handed the same
  worker-hosted client, so a row written in one is visible in the other.
- The README is a feature list plus install and development pointers. It links to the docs site
  rather than repeating anything from it. Package READMEs are short summaries with the same rule.
- Documentation is part of the change, not a follow-up. A change that alters behaviour and leaves
  the docs describing the old behaviour is unfinished, however green the tests are.
- The machine-readable set — `/llms.txt`, `/llms-full.txt`, the `.md` twin of every page,
  `/agent-rules.md` — is generated from the MDX by `apps/site/scripts/generate-llms.mjs`. Update
  the page and those follow. Never edit the generated files.

## Claims go stale silently

Most of this documentation describes what Minnow _is_: what it requires, what it supports, what it
refuses. Prose is not tested, so when a change moves one of those lines, the sentence that said
otherwise stays perfectly convincing and wrong.

So when a change alters a capability or a requirement, find every sentence that claimed the old
one and update all of them — not the nearest page. Grep for the claim itself, across the docs, both
README layers, and the agents page:

```bash
rg -i "indexeddb" apps/site/content README.md packages/*/README.md
```

The places that make claims of this kind:

- **`apps/site/content/docs/reference/agents.mdx`** — its rules block is published as
  `/agent-rules.md` and pasted into other people's repositories, where it long outlives this
  release. It states the environment ("needs IndexedDB and `CompressionStream`", "no Node build"),
  the API shape, and the SQL forms to avoid.
- **`apps/site/content/docs/installation.mdx`** — the entry-point table and "Where it runs".
- **`apps/site/content/docs/storage/`** — what each block store costs and guarantees.
- **`README.md`** — the feature list, including sizes and the comparisons around them.
- **Package `README.md` files** — the one-paragraph summary of what each package is.

Adding an OPFS block store, for one example, is never one file: the agent rules say the engine
needs IndexedDB, installation says "Anything with IndexedDB and `CompressionStream`", the storage
guide lists the adapters, the README says blocks live on IndexedDB, and the rules tell a model to
reach for `MemoryBlockStore` in tests. Every one of them is then wrong, and no test says so.

What the suites do and do not cover:

- **Covered.** The SELECT guide's SQL runs against the retail dataset (`docs-sql.test.ts`), and
  so do the console's SQL chips (`queries.test.ts`). The committed SQLLogicTest profile runs in
  Node and in all three real browsers over IndexedDB and OPFS (`sqllogictest.spec.ts`), and the
  interaction-plan simulator (`testing/interaction-simulator.ts`) checks the SQL surface against
  a shadow model in Node and across real tabs (`interaction.spec.ts`); a seed that fails belongs
  in `regression-seeds.json` and its reduction in `simulator-regressions.test.ts`. The console's TypeScript snippets are both
  typechecked against the published declarations and executed (`snippets.test.ts`) — that suite
  also proves the whole editor pipeline offline, so a broken `paths` map or a declaration the
  resolver cannot follow fails in Vitest rather than in a browser. The SQL feature matrix is a
  fixture the engine is tested against, so that page cannot drift. `generate-llms.mjs` fails the
  build on a component it cannot render as markdown, and `pnpm run version:check` fails on a
  version claim that no longer matches the manifests or changelog.
- **Not covered.** Every sentence of prose, every capability claim, every number in the README,
  and the rules block. Those are yours to keep true.
