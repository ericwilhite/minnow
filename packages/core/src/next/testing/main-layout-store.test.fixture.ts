/**
 * A store written by main at a6e72266, before #121: manifest format 16, commit body 9. It holds a
 * table `m (k int NOT NULL)` and two committed INSERTs (41, 42), each with a request record in the
 * commit log, then a quiesce, so the root checkpoints both outcomes. Made with
 * write/test-support.ts `Harness("strict", "sim", 1)` on that commit, and frozen here as the
 * simulated disk's durable files (`SimDisk`), JSON with base64 contents, gzipped, base64.
 * Development formats are not supported predecessors (AGENTS.md): this is a store a later build
 * must refuse, typed, without changing it.
 */
export const MAIN_LAYOUT_STORE = [
  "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",
].join("");
