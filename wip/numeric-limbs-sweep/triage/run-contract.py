# Applies each surviving limbs.ts mutant (by sweep position) to a temp copy and runs limbs-contract.mts on it.
import json, subprocess, sys, os
os.chdir("/home/user/workspace/repo")
L = "packages/core/src/next/exec/kernels/limbs.ts"
src = open(L, encoding="utf-8").read()
D = ".amp/in/orb-backup/numeric/triage"
os.makedirs("/tmp/mut", exist_ok=True)
for line in open(f"{D}/limbs-survivors.jsonl"):
    m = json.loads(line)
    pos = m["pos"]
    assert src[pos:pos + len(m["o"])] == m["o"], m["n"]
    path = f"/tmp/mut/limbs-{m['n']}.ts"
    open(path, "w", encoding="utf-8").write(src[:pos] + m["r"] + src[pos + len(m["o"]):])
    try:
        p = subprocess.run(["node", "--no-warnings", f"{D}/limbs-contract.mts", path, "20000"], capture_output=True, text=True, timeout=60)
        out = (p.stdout + p.stderr).strip().replace("\n", " | ")[:400]
    except subprocess.TimeoutExpired:
        out = "TIMEOUT"
    print(json.dumps({"n": m["n"], "f": m["f"], "line": m["line"], "o": m["o"], "r": m["r"], "contract": out}, ensure_ascii=False), flush=True)
