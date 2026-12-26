import { connectWorkerClient, type Param } from "@minnowdb/core/client";
import { MinnowDatabase } from "../src/next/owner/database.js";
import { MemoryBackend } from "../src/next/storage/memory-store.js";
import { encodeStoreName } from "../src/next/store-name.js";
import {
  semanticCorpus,
  semanticOutcome,
  semanticFingerprint,
} from "../src/testing/semantic-corpus.js";
import { closeSemanticResources, semanticRunFailure } from "./semantic-cleanup.js";

function numberPlaceholders(sql: string): string {
  let out = "";
  let n = 0;
  let quote: string | null = null;
  for (const ch of sql) {
    if (quote !== null) {
      if (ch === quote) quote = null;
      out += ch;
    } else if (ch === "'" || ch === '"') {
      quote = ch;
      out += ch;
    } else if (ch === "?") {
      out += `$${String(++n)}`;
    } else {
      out += ch;
    }
  }
  return out;
}

/** The same 1.0 engine on both sides: in-process memory here, real worker storage over RPC there. */
export async function runSemanticEquivalence(kind: "indexeddb" | "opfs") {
  const name = `semantics-${crypto.randomUUID()}`;
  const workers: Worker[] = [];
  const spawn = (): Worker => {
    const url = new URL("./published-worker.ts", import.meta.url);
    url.searchParams.set("store", kind);
    const worker = new Worker(url, { type: "module" });
    workers.push(worker);
    return worker;
  };
  const client = connectWorkerClient({
    database: name,
    locks: navigator.locks,
    createOwnerWorker: spawn,
    openBroker: null,
    context: () => ({
      kind: "page",
      visible: true,
      platform: { mobile: false },
      superseded: false,
    }),
    platform: { mobile: false },
  });
  const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
  let compared = 0;
  let result: { compared: number; failures: number } | undefined;
  const failures: unknown[] = [];
  try {
    await client.ready();
    for (const db of [database, client]) {
      await db.execute("CREATE TABLE semantic_rows (id INTEGER)");
      await db.execute("INSERT INTO semantic_rows VALUES (1),(2)");
    }
    for (const testCase of semanticCorpus()) {
      const sql = numberPlaceholders(testCase.sql);
      const params = (testCase.params ?? []) as readonly Param[];
      const expected = await semanticOutcome(async () => {
        const res = await database.query(sql, params);
        return {
          columns: res.columns.map((c) => ({ name: c.name, sqlType: c.sqlType })),
          rows: res.rows(),
        };
      });
      // Run twice per case: first cold plan, second cached plan across real worker RPC.
      for (let pass = 0; pass < 2; pass += 1) {
        const actual = await semanticOutcome(async () => {
          const res = await client.query(sql, params);
          return {
            columns: res.columns.map((c) => ({ name: c.name, sqlType: c.sqlType })),
            rows: res.rows(),
          };
        });
        if (semanticFingerprint(actual) !== semanticFingerprint(expected))
          throw new Error(
            `Semantic worker drift: ${sql}; pass=${String(pass)}; expected=${semanticFingerprint(expected)}; actual=${semanticFingerprint(actual)}`,
          );
        compared += 1;
      }
    }
    result = { compared, failures: 0 };
  } catch (error) {
    failures.push(error);
  } finally {
    failures.push(
      ...(await closeSemanticResources(
        {
          terminate() {
            for (const worker of workers) worker.terminate();
          },
        },
        () => client.close(),
        () => database.close(),
        async () => {
          if (kind === "opfs") {
            const root = await navigator.storage.getDirectory();
            const ns = await root.getDirectoryHandle("minnow-core").catch(() => null);
            if (ns !== null) {
              await ns
                .removeEntry(encodeStoreName(name), { recursive: true })
                .catch((error: unknown) => {
                  if (!(error instanceof DOMException && error.name === "NotFoundError"))
                    throw error;
                });
            }
          } else {
            await new Promise<void>((resolve, reject) => {
              const request = indexedDB.deleteDatabase(`minnow-core:${name}`);
              request.onsuccess = () => resolve();
              request.onerror = () =>
                reject(request.error ?? new Error("Semantic database deletion failed"));
              request.onblocked = () => reject(new Error("Semantic database deletion blocked"));
            });
          }
        },
      )),
    );
  }
  if (failures.length > 0) throw semanticRunFailure(failures);
  if (result === undefined) throw new Error("Semantic comparison result is missing");
  return result;
}
