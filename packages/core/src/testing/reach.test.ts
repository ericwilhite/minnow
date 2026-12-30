import { describe, expect, it, vi } from "vitest";
import { createReach } from "./reach.js";

describe("declared reach", () => {
  it("fails for a state too few histories entered, counting each history once", () => {
    vi.stubEnv("MINNOW_SEED", "");
    const reach = createReach("calibration", ["often", "once", "never"], { minimum: 2 });
    for (let history = 0; history < 3; history += 1) {
      reach.beginHistory();
      reach.reach("often");
      reach.reach("often");
      if (history === 0) reach.reach("once");
    }
    expect(reach.counts().get("often")).toBe(3);
    expect(() => reach.assertReached()).toThrow(
      "of 3 generated histories, fewer than 2 reached these states, so their laws were not enforced there: once (1), never (0)",
    );
    vi.unstubAllEnvs();
  });

  it("refuses an undeclared state and stands aside when no history ran", () => {
    const reach = createReach("calibration", ["declared"]);
    expect(() => reach.assertReached()).not.toThrow();
    reach.beginHistory();
    expect(() => reach.reach("other" as "declared")).toThrow("undeclared reach state other");
  });
});
