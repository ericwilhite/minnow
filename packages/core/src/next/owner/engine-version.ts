/**
 * This build's place in the order of Minnow builds: major × 1,000,000 + minor × 1,000 + patch of
 * `@minnowdb/core`'s version. The newest build among the open tabs runs the database (election.ts
 * "Version skew"). A pre-release has the number of its release, so tabs never move the database
 * between the two. `scripts/version.mts` writes it and checks it.
 */
export const ENGINE_VERSION = 1_000_000;
