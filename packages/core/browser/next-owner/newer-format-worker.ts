/**
 * Makes a database that no tab has open look as a later build's upgrade leaves it: both roots need
 * a reader newer than this build (root-slot.ts layout). For browser-tests/next-owner-multitab.spec.ts.
 */
import { xxHash32 } from "../../dist/next/hash/xxhash32.js";

const NEWER_READER = 1_000;

function raise(bytes: Uint8Array): void {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  view.setUint32(16, NEWER_READER, true);
  view.setUint32(bytes.length - 4, xxHash32(bytes, 0, 0, bytes.length - 4), true);
}

async function opfs(name: string): Promise<number> {
  const root = await navigator.storage.getDirectory();
  const directory = await (
    await root.getDirectoryHandle("minnow-core")
  ).getDirectoryHandle(encodeURIComponent(name));
  let raised = 0;
  for (const slot of ["root-0", "root-1"]) {
    const file = await (await directory.getFileHandle(slot)).createSyncAccessHandle();
    const bytes = new Uint8Array(file.getSize());
    file.read(bytes, { at: 0 });
    if (bytes.length > 0) {
      raise(bytes);
      file.write(bytes, { at: 0 });
      file.flush();
      raised++;
    }
    file.close();
  }
  return raised;
}

function indexedDb(name: string): Promise<number> {
  return new Promise((resolve, reject) => {
    const opening = indexedDB.open(`minnow-core:${name}`);
    opening.onerror = () => reject(opening.error ?? new Error("cannot open"));
    opening.onsuccess = () => {
      let raised = 0;
      const tx = opening.result.transaction("roots", "readwrite");
      const roots = tx.objectStore("roots");
      for (const slot of ["slot-0", "slot-1"]) {
        const reading = roots.get(slot);
        reading.onsuccess = () => {
          if (reading.result === undefined) return;
          const bytes = new Uint8Array(reading.result as ArrayBuffer);
          raise(bytes);
          roots.put(bytes.buffer, slot);
          raised++;
        };
      }
      tx.oncomplete = () => {
        opening.result.close();
        resolve(raised);
      };
      tx.onabort = () => reject(tx.error ?? new Error("aborted"));
    };
  });
}

self.onmessage = (event: MessageEvent<{ name: string; store: "opfs" | "indexeddb" }>) => {
  const { name, store } = event.data;
  (store === "opfs" ? opfs(name) : indexedDb(name)).then(
    (raised) => self.postMessage({ raised }),
    (error: unknown) => self.postMessage({ error: String(error) }),
  );
};
