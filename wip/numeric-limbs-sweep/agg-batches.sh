#!/usr/bin/env bash
# NUMERIC sweep of limbs.ts with aggregate/window suites, batches of 50, one worker each.
cd /home/user/workspace/sweep-wt
ids() { for n in "$@"; do printf 'next/exec/kernels/limbs.ts:M%s,' $n; done | sed 's/,$//'; }
for start in ${STARTS:-1 51 101 151 201 251 301 351 401 451}; do
  rm -rf /tmp/ga-$start
  npx oracle-gaps --package packages/core --config vitest.oracles-scratch.config.ts --source src/next/exec/kernels/limbs.ts --seed 1 --out /tmp/ga-$start --no-store --ordinary --contexts 1 --test-timeout 120000 --hang-limit 60000 --only "$(ids $(seq $start $((start+49))))" > /tmp/ga-$start.log 2>&1
  echo "$start exit $? $(grep '^oracle-gaps: done' /tmp/ga-$start.log | tail -1)"
done
echo ALL-DONE
