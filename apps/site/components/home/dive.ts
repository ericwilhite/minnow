export interface Stop {
  x: number;
  y: number;
  width: number;
}

export type Route = readonly [Stop, ...Stop[]];

/** Ease in real time, independent of scroll event frequency or screen refresh rate. */
export function glide(depth: number, target: number, elapsedMs: number) {
  const distance = target - depth;
  if (Math.abs(distance) < 0.25) return target;
  // Limit big wheel steps to 800px/s along the page, then coast to a stop.
  const step = Math.abs(distance) * -Math.expm1(-elapsedMs / 165);
  return depth + Math.sign(distance) * Math.min(step, 0.8 * elapsedMs);
}

/** Stops are ordered by depth in the document. Ease sideways so the fish turns at each bank. */
export function dive(route: Route, depth: number): Stop {
  let from = route[0];
  if (depth <= from.y) return from;
  for (const to of route) {
    if (depth <= to.y) {
      const t = (depth - from.y) / (to.y - from.y);
      const ease = t * t * (3 - 2 * t);
      return {
        y: depth,
        x: from.x + (to.x - from.x) * ease,
        width: from.width + (to.width - from.width) * ease,
      };
    }
    from = to;
  }
  return from;
}

/** The sprite faces left. Mirror it for rightward travel and pitch its nose into the current. */
export function heading(dx: number, dy: number) {
  const angle = (Math.atan2(-dy, Math.abs(dx)) * 180) / Math.PI;
  return { facing: dx > 0 ? -1 : 1, tilt: Math.max(-76, Math.min(76, angle)) };
}
