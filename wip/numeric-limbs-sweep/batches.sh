#!/usr/bin/env bash
# Resumes the NUMERIC oracle-gaps sweep in batches of 50 mutants, one worker each, so it fits in memory.
cd /home/user/workspace/repo
run() { # $1 label, $2 source, $3 id list
  rm -rf /tmp/gn-$1
  npx oracle-gaps --package packages/core --config vitest.oracles-scratch.config.ts --source $2 --seed 1 --out /tmp/gn-$1 --no-store --ordinary --contexts 1 --test-timeout 120000 --hang-limit 30000 ${3:+--only "$3"} > /tmp/gn-$1.log 2>&1
  echo "$1 exit $? $(grep '^oracle-gaps: done' /tmp/gn-$1.log | tail -1)"
}
ids() { for n in "$@"; do printf 'next/exec/kernels/limbs.ts:M%s,' $n; done | sed 's/,$//'; }
run div src/next/exec/kernels/decimal-div.ts ""
run l0 src/next/exec/kernels/limbs.ts "$(ids 105 106 108)"
for start in 285 335 385 435; do run l$start src/next/exec/kernels/limbs.ts "$(ids $(seq $start $((start+49))))"; done
echo ALL-DONE
