# Replays sweep survivors (limbs.ts by contract-results, decimal-div.ts by gn-div) in a worktree.
# Usage: replay.py <worktree> <vitest -t filter or ""> <test files...>
import json, subprocess, sys, os
wt, filt, files = sys.argv[1], sys.argv[2], sys.argv[3:]
os.chdir(wt)
K = "packages/core/src/next/exec/kernels"
D = "/home/user/workspace/repo/.amp/in/orb-backup/numeric/triage"
muts = []
for l in open(f"{D}/contract-results.jsonl"):
    m = json.loads(l)
    if m["f"] in ("multiplyTo", "divideTo"):
        muts.append(("limbs.ts", m["n"], m["contract"]))
pos = {}
for l in open(f"{D}/limbs-survivors.jsonl"):
    m = json.loads(l); pos[("limbs.ts", m["n"])] = (m["pos"], m["o"], m["r"])
for r in json.load(open("/tmp/gn-div/results.json"))["results"]:
    if r["outcome"] != "killed":
        muts.append(("decimal-div.ts", r["number"], "")); pos[("decimal-div.ts", r["number"])] = (r["position"], r["original"], r["replacement"])
for f, n, contract in muts:
    path = f"{K}/{f}"; src = open(path, encoding="utf-8").read()
    p, o, r = pos[(f, n)]
    assert src[p:p + len(o)] == o, (f, n)
    open(path, "w", encoding="utf-8").write(src[:p] + r + src[p + len(o):])
    try:
        cmd = ["npx", "vitest", "run", "--project", "unit", *files] + (["-t", filt] if filt else [])
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=600).stdout
        line = [x.strip() for x in out.splitlines() if "Tests " in x]
        kind = "OVER" if contract and "false though" in contract and all("false though" in c for c in contract.split(" | ")) else ("ok" if contract == "ok" else "WRONG" if contract else "-")
        print(json.dumps({"f": f, "n": n, "contract": kind, "result": line[-1] if line else "?"}), flush=True)
    finally:
        open(path, "w", encoding="utf-8").write(src)
