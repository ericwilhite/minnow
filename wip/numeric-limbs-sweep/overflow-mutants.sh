#!/usr/bin/env bash
# Applies each addTo overflow mutant to limbs.ts, runs pglite.test.ts filtered by $2 (test name), restores.
cd /home/user/workspace/numeric-wt
F=packages/core/src/next/exec/kernels/limbs.ts
ORIG='  return !(signA === signB \&\& signR !== signA);'
declare -A M=(
  [never-overflow]='  return true;'
  [drop-sign-eq]='  return !(signR !== signA);'
  [drop-result-check]='  return !(signA === signB);'
  [signB-ignores-subtract]='__SIGNB__'
  [min-special-true]='__MIN__'
)
for name in "${!M[@]}"; do
  cp $F /tmp/limbs.orig
  case "${M[$name]}" in
    __SIGNB__) sed -i 's/const signB = ((b\[bo + 3\] ?? 0) >>> 31) ^ (subtract ? 1 : 0);/const signB = (b[bo + 3] ?? 0) >>> 31;/' $F ;;
    __MIN__) sed -i 's/    return signA === 1;/    return true;/' $F ;;
    *) sed -i "s/^$ORIG\$/${M[$name]}/" $F ;;
  esac
  if cmp -s $F /tmp/limbs.orig; then echo "$name: NOT APPLIED"; continue; fi
  out=$(timeout 600 npx vitest run --project unit $3 -t "$2" 2>&1 | grep -E "Tests +[0-9]")
  cp /tmp/limbs.orig $F
  echo "$name: $out"
done
