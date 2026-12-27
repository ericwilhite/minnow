import { useRef, useState } from "react";
import { homeSizes, type HomeSize } from "@/bench/home-reads";
import { isArchived } from "@/lib/versions";
import sizes from "@/components/bench/library-sizes.json";
import recorded from "./recorded.json";
import styles from "./comparison.module.css";

export interface RunOptions {
  size: HomeSize;
  includePglite: boolean;
  includeIndexedDb: boolean;
}

export function LocalRun({
  label,
  defaultIndexedDb,
  start,
}: {
  label: string;
  defaultIndexedDb: boolean;
  start: (options: RunOptions) => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null);
  const [isolated, setIsolated] = useState(true);
  const [size, choose] = useState<HomeSize>("small");
  const [includeIndexedDb, setIncludeIndexedDb] = useState(defaultIndexedDb);
  const [includePglite, include] = useState(false);
  const download = sizes.engines.reduce(
    (sum, engine) => (engine.id === "pglite" && !includePglite ? sum : sum + engine.totalGzipBytes),
    0,
  );
  const peak = Math.max(
    ...recorded.memory[size].pglite.map((run) => run.peakBytes - run.baselineBytes),
  );
  return (
    <>
      <button
        type="button"
        onClick={() => {
          setIsolated(window.crossOriginIsolated);
          setIncludeIndexedDb(defaultIndexedDb);
          dialog.current?.showModal();
        }}
      >
        {label}
      </button>
      <dialog ref={dialog} className={styles.dialog} aria-labelledby="local-run-title">
        <h3 id="local-run-title">Run in this browser</h3>
        <p>Choose one dataset. Each database runs the three queries once after warm-up.</p>
        {!isolated && (
          <p className={styles.reload}>
            Turso needs cross-origin isolation.
            {!isArchived && (
              <>
                {" "}
                <button
                  type="button"
                  className={styles.toggle}
                  onClick={() => window.location.reload()}
                >
                  Reload this page
                </button>{" "}
                to include it.
              </>
            )}
          </p>
        )}
        <fieldset>
          <legend>Dataset size</legend>
          {homeSizes.map(({ id, name, rows }) => (
            <label key={id}>
              <input
                type="radio"
                name="dataset"
                value={id}
                checked={size === id}
                onChange={() => {
                  choose(id);
                  include(false);
                }}
              />
              <span>
                {name}
                <small>{rows.toLocaleString("en-US")} rows</small>
              </span>
            </label>
          ))}
        </fieldset>
        <label className={styles.include}>
          <input
            type="checkbox"
            checked={includePglite}
            onChange={(event) => include(event.target.checked)}
            aria-describedby="memory-note"
          />
          Include PGlite
        </label>
        <p id="memory-note">
          PGlite used up to {(peak / 1073741824).toFixed(2)} GiB of extra renderer memory at this
          size. Leave it off if memory is limited.
        </p>
        <label className={styles.include}>
          <input
            type="checkbox"
            checked={includeIndexedDb}
            onChange={(event) => setIncludeIndexedDb(event.target.checked)}
            aria-describedby="indexeddb-note"
          />
          Include IndexedDB
        </label>
        <p id="indexeddb-note">
          The browser reads individual records and runs the queries in JavaScript. Loading the large
          dataset can take longer.
        </p>
        <div className={styles.actions}>
          <button type="button" className={styles.toggle} onClick={() => dialog.current?.close()}>
            Cancel
          </button>
          <button
            type="button"
            onClick={() => {
              dialog.current?.close();
              start({ size, includePglite, includeIndexedDb });
            }}
          >
            Run benchmark · ~{Math.round(download / 1048576)} MiB
          </button>
        </div>
      </dialog>
    </>
  );
}
