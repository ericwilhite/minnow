# NUMERIC limbs.ts mutation sweep: handoff (WIP, never merge)

This branch holds tooling and partial data only. It has no engine or test changes. Delete it once
the work below lands.

## Where the work stands

The coordinator's list for `packages/core/src/next/exec/kernels/limbs.ts`:

1. multiplyTo, divideTo and the decimal-div gaps. **Done and merged** (#169, #172, #176, #178).
2. Grouped SUM near ±2^127 through `agg/states.ts`. **In progress, no code written.**
3. scaleUp, compare, leadingDigitOf and the conversion helpers (setBigInt, toDouble, toBigInt,
   fitsInt64, setInt64). **Not started.**

## Item 2 findings

- **Window decimal SUM does not use limbs.ts.** `window-decimal.ts` merges frames with BigInt
  (`mergeDecimalWindow`, `align`). Window SUM near 2^127 cannot kill limbs mutants. Drop window
  SUM from item 2.
- In `agg/states.ts`, limbs functions run in these places:
  - `ExactSums.addCarry` (addTo, overflow moves ±2^128 into the BigInt offset)
  - `ExactSums.total` (addTo)
  - `big`/`set` (toBigInt/setBigInt)
  - fixed-scale SUM rescale (`scaleUp` at about lines 1980 and 1988)
  - AVG emit (`toDouble`)
  - int64 emit (`fitsInt64`)
  - decimal MIN/MAX across scales (`scaleUp` + `compareLimbs` at about line 2265)
- `agg/aggregate-pglite.test.ts` already has a seeded PG property, "NUMERIC SUM / AVG / MIN / MAX
  around ±2^127 at one scale, any batching". It covers carry overflow, returning inside 128 bits,
  and batch splits from 1 to 8. Gaps it has:
  - It never generates exactly −2^127 (its range is ±[2^125, 2^127−1]).
  - It uses one scale per case, so the scaleUp/compareLimbs MIN/MAX path is mostly left to the
    main property's `numArb`.
- Already established with the aggregate suites (agg/numeric-fixed, agg/review-1,
  testing/executor-numeric-fixed):
  - Over-reporting addTo mutants are not harmless for SUM, because addCarry adds ±2^128 on a
    false overflow. Those suites kill them.
  - They also kill "never report overflow".
  - They miss "MIN-special→true" and "signB ignores subtract"; #169 kills both.

## Sweep status

- Aggregate-inclusive oracle-gaps sweep of limbs.ts, seed 1. **Only M1–M50 are done:
  20 gaps** (`results/ga-1/summary.md`).
- M51–M500 were not run. The orb paused mid-batch, the vitest worker died, and `--hang-limit`
  never fired. If a batch's log shows "busy … for N s" with no vitest child process, restart it.
- Survivors from the earlier kernel-only sweep, by mutant number range
  (`triage/limbs-survivors.jsonl`):

  | Function       | Survivors | Mutants  |
  | -------------- | --------- | -------- |
  | addTo          | 26        | M50–81   |
  | scaleUp        | 17        | M93–119  |
  | fitsInt64      | 8         | M184–194 |
  | compare        | 14        | M199–217 |
  | setBigInt      | 17        | M218–234 |
  | toBigInt       | 13        | M235–247 |
  | toDouble       | 14        | M248–263 |
  | leadingDigitOf | 23        | M352–380 |

  Rerunning M51–M263 with the aggregate suites tells you which of these the aggregate paths
  already kill. That is the input for items 2 and 3.

## How to run

1. Make a worktree at origin/main and `npm install -D @tanstack/oracles` there. Install it in the
   worktree only, never commit it.
2. Copy `vitest.oracles-agg.config.ts` to `packages/core/vitest.oracles-scratch.config.ts`.
3. Copy `numeric.oracle.test.ts` to `packages/core/src/next/exec/kernels/`.
4. Run `STARTS='51 101 151 201 251' agg-batches.sh`. Set the worktree path in the script first;
   it is hardcoded to `/home/user/workspace/sweep-wt`. Results go to
   `/tmp/ga-<start>/{summary.md,results.json}`, and each batch takes about 10 minutes.
5. Kill check:
   - `node --no-warnings triage/limbs-contract.mts <limbs.ts> 20000` is a BigInt contract
     checker for every limbs export.
   - `triage/replay.py` replays one mutant against chosen suites.

## Rulings to keep

- Zero added CI cost. Don't adopt TanStack Oracles in CI; the sweep is hand-run only.
- Don't touch test config or CI files; another thread owns them. The scratch config stays
  uncommitted outside this wip branch.
- Every PR is opened with `gh pr create --draft` and stays a draft. The merge thread marks PRs
  ready. Push with `git push --no-verify`, because the pre-push gate OOMs a 7 GB orb. Run the
  format check first.
- Reviews:
  - Tests-only PRs get one review.
  - Engine changes get two.
  - The coordinator's latest ruling: new second reviews use Astra high instead of Opus. Gemini is
    out, so adversarial passes stay on Opus.
- Leave mutants that only over-report overflow, except in addTo, where SUM turns them into wrong
  answers.
- Commit messages in generated-suite areas carry Law/RED/GREEN/Mutant/Reach/Limits (AGENTS.md).
  Credit reach states only where the law is actually exercised.
- Each item gets its own draft PR, judged against PG, that fails its surviving mutants on both
  committed seeds.
