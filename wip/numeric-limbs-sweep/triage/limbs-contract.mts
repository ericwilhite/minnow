// Checks one copy of limbs.ts against BigInt contracts for every exported function.
// Usage: node limbs-contract.mts <path to limbs.ts> [cases]. Prints "ok" or the first violation per function.
// Over-reporting overflow (returning false where the value fits) is allowed: callers then use BigInt.
import { pathToFileURL } from "node:url";

const L = await import(pathToFileURL(process.argv[2] ?? "").href);
const CASES = Number(process.argv[3] ?? 4000);
const MIN = -(1n << 127n);
const MAX = (1n << 127n) - 1n;
let state = 0x9e3779b9;
const rnd = () => {
  state ^= state << 13;
  state ^= state >>> 17;
  state ^= state << 5;
  return (state >>> 0) / 4294967296;
};
const int = (n: number) => Math.floor(rnd() * n);
const bits = (n: number) => {
  let v = 0n;
  for (let i = 0; i < n; i += 30) v = (v << 30n) | BigInt(int(2 ** 30));
  return n === 0 ? 0n : v & ((1n << BigInt(n)) - 1n);
};
const P10 = Array.from({ length: 39 }, (_, k) => 10n ** BigInt(k));
/** Values that stress limb, half-limb, sign and decimal boundaries. */
function value(maxBits = 127): bigint {
  const pick = int(8);
  const w = 1 + int(maxBits);
  let v: bigint;
  if (pick === 0) v = BigInt(int(200) - 100);
  else if (pick === 1) v = (1n << BigInt(int(maxBits))) + BigInt(int(9) - 4);
  else if (pick === 2) v = P10[int(Math.min(39, Math.floor(maxBits * 0.30103) + 1))]! + BigInt(int(9) - 4);
  else if (pick === 3) v = (1n << BigInt(w)) - 1n;
  else if (pick === 4) v = bits(w) | (1n << BigInt(w - 1));
  else if (pick === 5) v = (bits(w) >> 16n) << 16n; // zero low half-limbs
  else v = bits(w);
  v = rnd() < 0.5 ? -v : v;
  const top = maxBits >= 127 ? MAX : (1n << BigInt(maxBits)) - 1n;
  if (v > top) v = top;
  if (v < -top - (maxBits >= 127 ? 1n : 0n)) v = -top;
  return v;
}
const fits = (v: bigint) => v >= MIN && v <= MAX;
const T = new Uint32Array(4 * 8);
function put(at: number, v: bigint) {
  const u = BigInt.asUintN(128, v);
  for (let k = 0; k < 4; k++) T[at * 4 + k] = Number((u >> BigInt(32 * k)) & 0xffffffffn);
}
function get(t: Uint32Array, at: number): bigint {
  let u = 0n;
  for (let k = 3; k >= 0; k--) u = (u << 32n) | BigInt(t[at * 4 + k] ?? 0);
  return BigInt.asIntN(128, u);
}
const abs = (v: bigint) => (v < 0n ? -v : v);
const show = (...xs: unknown[]) => xs.map((x) => (typeof x === "bigint" ? `${x}n` : String(x))).join(" ");
const failures: Record<string, string> = {};
function check(name: string, body: () => string | undefined) {
  if (name in failures) return;
  let why: string | undefined;
  try {
    why = body();
  } catch (e) {
    why = `threw ${String(e)}`;
  }
  if (why !== undefined) failures[name] = why;
}

for (let i = 0; i < CASES; i++) {
  const a = value();
  const b = value();
  const op = rnd() < 0.5;
  check("addTo", () => {
    put(0, a);
    put(1, b);
    const exact = op ? a - b : a + b;
    const ok = L.addTo(T, 2, T, 0, T, 1, op);
    if (ok && (!fits(exact) || get(T, 2) !== exact)) return show(a, op ? "-" : "+", b, "→", get(T, 2), ok);
    if (!ok && fits(exact) && abs(exact) < 1n << 126n) return show(a, op ? "-" : "+", b, "false far from the boundary");
  });
  const ma = value(int(128)), mb = value(int(128));
  check("multiplyTo", () => {
    put(0, ma);
    put(1, mb);
    const exact = ma * mb;
    const ok = L.multiplyTo(T, 2, T, 0, T, 1);
    if (ok && (!fits(exact) || get(T, 2) !== exact)) return show(ma, "*", mb, "→", get(T, 2));
    if (!ok && abs(exact) < 1n << 126n) return show(ma, "*", mb, "false though it fits");
  });
  check("multiplyTo aliased", () => {
    put(2, ma);
    put(1, mb);
    const exact = ma * mb;
    const ok = L.multiplyTo(T, 2, T, 2, T, 1);
    if (ok && (!fits(exact) || get(T, 2) !== exact)) return show(ma, "*", mb, "aliased →", get(T, 2));
  });
  const e = int(40);
  check("scaleUp", () => {
    put(3, a);
    const exact = a * 10n ** BigInt(e);
    const ok = L.scaleUp(T, 3, e);
    if (ok && (!fits(exact) || get(T, 3) !== exact)) return show(a, "·10^", e, "→", get(T, 3));
    if (!ok && abs(exact) < 1n << 126n) return show(a, "·10^", e, "false though it fits");
  });
  check("compare", () => {
    put(0, a);
    put(1, rnd() < 0.2 ? a : b);
    const y = get(T, 1);
    const want = a < y ? -1 : a > y ? 1 : 0;
    const got = L.compare(T, 0, T, 1);
    if (got !== want) return show(a, "cmp", y, "→", got);
  });
  check("fitsInt64", () => {
    const v = rnd() < 0.5 ? value(64) : a;
    put(0, v);
    const want = v >= -(1n << 63n) && v < 1n << 63n;
    if (L.fitsInt64(T, 0) !== want) return show(v, "fitsInt64 →", !want);
  });
  check("setBigInt", () => {
    const v = rnd() < 0.2 ? (rnd() < 0.5 ? MAX + BigInt(int(3)) : MIN - BigInt(int(3))) : a;
    const ok = L.setBigInt(T, 4, v);
    if (ok !== fits(v)) return show(v, "setBigInt →", ok);
    if (ok && get(T, 4) !== v) return show(v, "setBigInt wrote", get(T, 4));
  });
  check("toBigInt", () => {
    put(0, a);
    const got = L.toBigInt(T, 0);
    if (got !== a) return show(a, "toBigInt →", got);
  });
  check("toDouble", () => {
    put(0, a);
    const got = L.toDouble(T, 0);
    const want = Number(a);
    if (abs(a) <= 1n << 53n ? got !== want : Math.abs(got - want) > Math.abs(want) * 2 ** -50)
      return show(a, "toDouble →", got);
  });
  check("setNumber", () => {
    const v = Number(value(53));
    L.setNumber(T, 0, v);
    if (get(T, 0) !== BigInt(v)) return show(v, "setNumber →", get(T, 0));
  });
  check("setInt64/storeInt64", () => {
    const v = value(64);
    const words = L.int64Words(BigInt64Array.of(BigInt.asIntN(64, v)));
    L.setInt64(T, 0, words, 0);
    if (get(T, 0) !== BigInt.asIntN(64, v)) return show(v, "setInt64 →", get(T, 0));
    const out = new BigInt64Array(1);
    L.storeInt64(T, 0, L.int64Words(out), 0);
    if (out[0] !== BigInt.asIntN(64, v)) return show(v, "storeInt64 →", out[0]);
  });
  check("negate/sign/isZero", () => {
    const v = rnd() < 0.1 ? 0n : a;
    put(0, v);
    const s = v < 0n ? -1 : v > 0n ? 1 : 0;
    if (L.sign(T, 0) !== s || L.isZero(T, 0) !== (v === 0n) || L.isNegative(T, 0) !== v < 0n)
      return show(v, "sign/isZero/isNegative wrong");
    L.negate(T, 0);
    if (get(T, 0) !== BigInt.asIntN(128, -v)) return show(v, "negate →", get(T, 0));
    L.copy(T, 5, T, 0);
    if (get(T, 5) !== get(T, 0)) return show(v, "copy");
  });
  check("digitCount", () => {
    const v = a === MIN ? MAX : a;
    put(0, v);
    const want = abs(v).toString().length;
    const got = L.digitCount(T, 0);
    if (got !== want) return show(v, "digitCount →", got);
  });
  check("leadingDigitOf", () => {
    // Baseline bug, reported separately: |v| ≥ 10^38 can overflow (first+1)·10^shift.
    const v = abs(a) >= 10n ** 38n ? a / 10n : a;
    const s = int(30);
    put(0, v);
    const out = new Int32Array(2);
    L.leadingDigitOf(T, 0, s, out);
    let want: [number, number] = [0, 0];
    if (v !== 0n) {
      const x = abs(v);
      const exponent = x.toString().length - 1 - s;
      const weight = Math.floor(exponent / 4);
      const shift = s + 4 * weight;
      want = [weight, Number(shift >= 0 ? x / 10n ** BigInt(shift) : x * 10n ** BigInt(-shift))];
    }
    if (out[0] !== want[0] || out[1] !== want[1]) return show(v, "scale", s, "→", out[0], out[1], "want", ...want);
  });
  // divideTo: n, d not MIN, d ≠ 0; quotient truncated or rounded half away from zero.
  const n = a === MIN ? MAX : a;
  let d = value(int(127) + 1);
  if (d === 0n || d === MIN) d = 7n;
  const round = rnd() < 0.5;
  check(round ? "divideTo round" : "divideTo trunc", () => {
    put(0, n);
    put(1, d);
    let q = n / d;
    const r = n - q * d;
    if (round && 2n * abs(r) >= abs(d)) q += (n < 0n) === (d < 0n) ? 1n : -1n;
    const ok = L.divideTo(T, 2, T, 0, T, 1, round);
    if (ok && get(T, 2) !== q) return show(n, "/", d, round ? "round" : "trunc", "→", get(T, 2), "want", q);
    if (!ok && abs(q) < 1n << 48n && abs(d) < 1n << 124n && abs(n) < 1n << 126n) return show(n, "/", d, "false though small");
  });
}
check("POWERS_OF_TEN", () => {
  for (let k = 0; k < 39; k++) if (get(L.POWERS_OF_TEN, k) !== 10n ** BigInt(k)) return `10^${k}`;
});
const names = Object.keys(failures);
console.log(names.length === 0 ? "ok" : names.map((k) => `${k}: ${failures[k]}`).join("\n"));
