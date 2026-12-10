# Oracle check report

Run a4650a1f2843. Inputs: 1 source files, 1 oracle files, 14 ordinary test files, 0 authored mutants, seed 1, pool threads; a partial run (--only, --sample, or --diff-base).

50 mutants (0 authored). 30 killed by a law on a reproducible route, 0 crashed production, **20 gaps**.

## Baseline

```text
oracle-gaps: baseline pass src/next/exec/agg/aggregate-pglite.test.ts (ordinary): 12 tests
oracle-gaps: baseline pass src/next/exec/agg/fused.test.ts (ordinary): 4 tests
oracle-gaps: baseline pass src/next/exec/agg/numeric-fixed.test.ts (ordinary): 6 tests
oracle-gaps: baseline pass src/next/exec/agg/review-1.test.ts (ordinary): 8 tests
oracle-gaps: baseline pass src/next/exec/agg/typed-layout.test.ts (ordinary): 8 tests
oracle-gaps: baseline pass src/next/exec/kernels/arith.test.ts (ordinary): 17 tests
oracle-gaps: baseline pass src/next/exec/kernels/decimal-cast-history.test.ts (ordinary): 3 tests
oracle-gaps: baseline pass src/next/exec/kernels/decimal-div.test.ts (ordinary): 4 tests
oracle-gaps: baseline pass src/next/exec/kernels/numeric.oracle.test.ts: 6 tests, 19 skipped
oracle-gaps: baseline pass src/next/exec/kernels/pglite.test.ts (ordinary): 19 tests
oracle-gaps: baseline pass src/next/exec/kernels/round-pglite.test.ts (ordinary): 3 tests
oracle-gaps: baseline pass src/next/exec/window-bigint-accounting.test.ts (ordinary): 4 tests
oracle-gaps: baseline pass src/next/exec/window.test.ts (ordinary): 39 tests
oracle-gaps: baseline pass src/next/testing/executor-numeric-fixed.test.ts (ordinary): 2 tests
oracle-gaps: baseline pass src/next/testing/numeric-range-postgres.test.ts (ordinary): 47 tests
oracle-gaps: baseline all 1 oracle file pass
```

## How to use this report

A gap is evidence that the oracle cannot see some difference in production. It does not say which model rule to add. For each gap:

1. State the law it reveals: one that is missing, misstated, or not enforced. Several gaps often reveal one law.
2. Name the law's authority: a contract document and section, or a maintainer decision.
3. Re-plan the oracle around that law: its grammar or domain, model, observations, or comparison. Do not patch the line, except dead code, whose gap says to remove the code.
4. Run the check again.

Rerun one mutant with `--only <id>`.

## Gaps

### fn <module> (src/next/exec/kernels/limbs.ts)

- **setup-error**, line 18: ` new Uint8Array(new Uint32Array([1]).buffer)[0] !== 1 ` → ` true `
  - Key: ` src/next/exec/kernels/limbs.ts#<module>:if-true:if ( new Uint8Array ( new Uint32Array ( [ 1 ] ) . buffer ) [ 0 ] !== 1 ) throw new Error ( "The executor's limb arithmetic assumes a little-endian platform" ) ; `; rerun: `--only next/exec/kernels/limbs.ts:M1`
  - Run an owner test that loads this module and asserts on its exports, so a failed load rejects the mutant.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts
  - Detail: The executor's limb arithmetic assumes a little-endian platform
- **branch-never-taken**, line 18: ` new Uint8Array(new Uint32Array([1]).buffer)[0] !== 1 ` → ` false `
  - Key: ` src/next/exec/kernels/limbs.ts#<module>:if-false:if ( new Uint8Array ( new Uint32Array ( [ 1 ] ) . buffer ) [ 0 ] !== 1 ) throw new Error ( "The executor's limb arithmetic assumes a little-endian platform" ) ; `; rerun: `--only next/exec/kernels/limbs.ts:M2`
  - Add an owner history where the condition on line 18 is true, so the branch it guards runs.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts
- **setup-error**, line 18: ` !== ` → ` === `
  - Key: ` src/next/exec/kernels/limbs.ts#<module>:binary-swap:if ( new Uint8Array ( new Uint32Array ( [ 1 ] ) . buffer ) [ 0 ] !== 1 ) throw new Error ( "The executor's limb arithmetic assumes a little-endian platform" ) ; `; rerun: `--only next/exec/kernels/limbs.ts:M3`
  - Run an owner test that loads this module and asserts on its exports, so a failed load rejects the mutant.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts
  - Detail: The executor's limb arithmetic assumes a little-endian platform

### fn setNumber (src/next/exec/kernels/limbs.ts)

- **not-observed**, line 36: ` < ` → ` <= `
  - Key: ` src/next/exec/kernels/limbs.ts#setNumber:binary-swap:const negative = v < 0 ; `; rerun: `--only next/exec/kernels/limbs.ts:M5`
  - Observe the value this code changes in `numeric-matches-postgresql > fixed seed 38423: generated`, and assert on it. Where the mutated code computes the same result as the original, add a history where it computes something different.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts

### fn setInt64 (src/next/exec/kernels/limbs.ts)

- **unreached**, line 48: ` ?? ` → ` && `
  - Key: ` src/next/exec/kernels/limbs.ts#setInt64:binary-swap:const hi = words [ index * 2 + 1 ] ?? 0 ; `; rerun: `--only next/exec/kernels/limbs.ts:M13`
  - Add an owner test that runs line 48 and asserts on its result.
- **unreached**, line 48: ` + ` → ` - `
  - Key: ` src/next/exec/kernels/limbs.ts#setInt64:arithmetic-swap:const hi = words [ index * 2 + 1 ] ?? 0 ; `; rerun: `--only next/exec/kernels/limbs.ts:M14`
  - Add an owner test that runs line 48 and asserts on its result.
- **unreached**, line 49: ` ?? ` → ` && `
  - Key: ` src/next/exec/kernels/limbs.ts#setInt64:binary-swap:t [ o ] = words [ index * 2 ] ?? 0 ; `; rerun: `--only next/exec/kernels/limbs.ts:M15`
  - Add an owner test that runs line 49 and asserts on its result.
- **unreached**, line 50: ` + ` → ` - `
  - Key: ` src/next/exec/kernels/limbs.ts#setInt64:arithmetic-swap:t [ o + 1 ] = hi ; `; rerun: `--only next/exec/kernels/limbs.ts:M16`
  - Add an owner test that runs line 50 and asserts on its result.
- **unreached**, line 51: ` === ` → ` !== `
  - Key: ` src/next/exec/kernels/limbs.ts#setInt64:binary-swap:const extension = hi >>> 31 === 1 ? 0xffff_ffff : 0 ; `; rerun: `--only next/exec/kernels/limbs.ts:M17`
  - Add an owner test that runs line 51 and asserts on its result.
- **unreached**, line 52: ` + ` → ` - `
  - Key: ` src/next/exec/kernels/limbs.ts#setInt64:arithmetic-swap:t [ o + 2 ] = extension ; `; rerun: `--only next/exec/kernels/limbs.ts:M18`
  - Add an owner test that runs line 52 and asserts on its result.
- **unreached**, line 53: ` + ` → ` - `
  - Key: ` src/next/exec/kernels/limbs.ts#setInt64:arithmetic-swap:t [ o + 3 ] = extension ; `; rerun: `--only next/exec/kernels/limbs.ts:M19`
  - Add an owner test that runs line 53 and asserts on its result.

### fn isZero (src/next/exec/kernels/limbs.ts)

- **not-distinguished**, line 71: ` ((t[o] ?? 0) | (t[o + 1] ?? 0) | (t[o + 2] ?? 0) | (t[o +... ` → ` undefined `
  - Key: ` src/next/exec/kernels/limbs.ts#isZero:return-undefined:return ( ( t [ o ] ?? 0 ) | ( t [ o + 1 ] ?? 0 ) | ( t [ o + 2 ] ?? 0 ) | ( t [ o + 3 ] ?? 0 ) ) === 0 ; `; rerun: `--only next/exec/kernels/limbs.ts:M34`
  - Add an owner history that uses the value returned on line 71, so that `undefined` in its place changes an asserted result, and assert on the result.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts
- **not-distinguished**, line 71: ` ?? ` → ` && `
  - Key: ` src/next/exec/kernels/limbs.ts#isZero:binary-swap:return ( ( t [ o ] ?? 0 ) | ( t [ o + 1 ] ?? 0 ) | ( t [ o + 2 ] ?? 0 ) | ( t [ o + 3 ] ?? 0 ) ) === 0 ;~3 `; rerun: `--only next/exec/kernels/limbs.ts:M37`
  - Add an owner history where the left operand of `??` on line 71 is truthy, so `??` and `&&` give different results, and assert on the result.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts
- **not-observed**, line 71: ` + ` → ` - `
  - Key: ` src/next/exec/kernels/limbs.ts#isZero:arithmetic-swap:return ( ( t [ o ] ?? 0 ) | ( t [ o + 1 ] ?? 0 ) | ( t [ o + 2 ] ?? 0 ) | ( t [ o + 3 ] ?? 0 ) ) === 0 ; `; rerun: `--only next/exec/kernels/limbs.ts:M38`
  - Observe the value this code changes in `numeric-matches-postgresql > fixed seed 38423: generated`, and assert on it. Where the mutated code computes the same result as the original, add a history where it computes something different.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts
- **not-distinguished**, line 71: ` ?? ` → ` && `
  - Key: ` src/next/exec/kernels/limbs.ts#isZero:binary-swap:return ( ( t [ o ] ?? 0 ) | ( t [ o + 1 ] ?? 0 ) | ( t [ o + 2 ] ?? 0 ) | ( t [ o + 3 ] ?? 0 ) ) === 0 ;~4 `; rerun: `--only next/exec/kernels/limbs.ts:M39`
  - Add an owner history where the left operand of `??` on line 71 is truthy, so `??` and `&&` give different results, and assert on the result.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts
- **not-observed**, line 71: ` + ` → ` - `
  - Key: ` src/next/exec/kernels/limbs.ts#isZero:arithmetic-swap:return ( ( t [ o ] ?? 0 ) | ( t [ o + 1 ] ?? 0 ) | ( t [ o + 2 ] ?? 0 ) | ( t [ o + 3 ] ?? 0 ) ) === 0 ;~2 `; rerun: `--only next/exec/kernels/limbs.ts:M40`
  - Observe the value this code changes in `numeric-matches-postgresql > fixed seed 38423: generated`, and assert on it. Where the mutated code computes the same result as the original, add a history where it computes something different.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts
- **not-distinguished**, line 71: ` ?? ` → ` && `
  - Key: ` src/next/exec/kernels/limbs.ts#isZero:binary-swap:return ( ( t [ o ] ?? 0 ) | ( t [ o + 1 ] ?? 0 ) | ( t [ o + 2 ] ?? 0 ) | ( t [ o + 3 ] ?? 0 ) ) === 0 ;~5 `; rerun: `--only next/exec/kernels/limbs.ts:M41`
  - Add an owner history where the left operand of `??` on line 71 is truthy, so `??` and `&&` give different results, and assert on the result.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts
- **not-observed**, line 71: ` + ` → ` - `
  - Key: ` src/next/exec/kernels/limbs.ts#isZero:arithmetic-swap:return ( ( t [ o ] ?? 0 ) | ( t [ o + 1 ] ?? 0 ) | ( t [ o + 2 ] ?? 0 ) | ( t [ o + 3 ] ?? 0 ) ) === 0 ;~3 `; rerun: `--only next/exec/kernels/limbs.ts:M42`
  - Observe the value this code changes in `numeric-matches-postgresql > fixed seed 38423: generated`, and assert on it. Where the mutated code computes the same result as the original, add a history where it computes something different.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts

### fn sign (src/next/exec/kernels/limbs.ts)

- **not-distinguished**, line 76: ` isZero(t, at) ` → ` undefined `
  - Key: ` src/next/exec/kernels/limbs.ts#sign:value-undefined:return isNegative ( t , at ) ? - 1 : isZero ( t , at ) ? 0 : 1 ;~2 `; rerun: `--only next/exec/kernels/limbs.ts:M45`
  - Add an owner history where the call on line 76 returns a value that changes an asserted result when it is `undefined`, and assert on the result.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts

### fn addTo (src/next/exec/kernels/limbs.ts)

- **not-distinguished**, line 103: ` ?? ` → ` && `
  - Key: ` src/next/exec/kernels/limbs.ts#addTo:binary-swap:const signA = ( a [ ao + 3 ] ?? 0 ) >>> 31 ; `; rerun: `--only next/exec/kernels/limbs.ts:M50`
  - Add an owner history where the left operand of `??` on line 103 is truthy, so `??` and `&&` give different results, and assert on the result.
  - Owners: /home/user/workspace/sweep-wt/packages/core/src/next/exec/kernels/numeric.oracle.test.ts

## First law to reject, by law

Each count credits only the first law that rejected a history: a later law on the same history is not checked. To test a law with no count, add a history that varies the input the law judges, and run the check again.

| Law | Mutants it rejected first |
|---|---|
| (unnamed) | 30 |
| pg | 30 |