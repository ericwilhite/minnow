import Link from "next/link";
import type { ReactNode } from "react";
import type { RankedDatabase } from "./ranking";
import { ChartBar } from "./chart-bar";
import recorded from "./recorded.json";
import styles from "./comparison.module.css";

export function RecordedSource() {
  const date = new Date(recorded.recordedAt).toLocaleDateString("en-US", {
    dateStyle: "medium",
    timeZone: "UTC",
  });
  return (
    <p className={styles.source}>
      Average of {recorded.runs} runs · Recorded on {recorded.cpu} ·{" "}
      {recorded.browser.split(".")[0]} · {recorded.os} · {date}
    </p>
  );
}

export function ResourceChart({
  metric,
  visible,
  children,
}: {
  metric: "Bundle size" | "Memory";
  visible: RankedDatabase[];
  children: ReactNode;
}) {
  const size = metric === "Bundle size";
  const data = visible.map(({ id, name, bundle, memory }) => ({
    id,
    name,
    version: size ? bundle.version : recorded.results.large[id].version,
    values: size ? [{ rows: 0, bytes: bundle.totalGzipBytes }] : memory,
  }));
  const max = Math.max(...data.flatMap((item) => item.values.map(({ bytes }) => bytes)));
  return (
    <>
      <table id="benchmark-table" aria-label={metric}>
        <thead>
          <tr>
            <th scope="col">Database</th>
            {!size && (
              <th scope="col" className={styles.count}>
                Rows
              </th>
            )}
            <th scope="col">{size ? "Gzipped bundle" : "Peak memory increase"}</th>
          </tr>
        </thead>
        {data.map(({ id, name, version, values }) => (
          <tbody key={id} data-engine={id}>
            {values.map(({ rows, bytes }, index) => (
              <tr key={rows}>
                {index === 0 && (
                  <th scope="rowgroup" rowSpan={values.length}>
                    {name}
                    <small>{version}</small>
                  </th>
                )}
                {!size && <td className={styles.count}>{rows / 1000}k</td>}
                <td>
                  <ChartBar
                    percent={(bytes / max) * 100}
                    value={bytes === 0 ? "0 B" : `${(bytes / 1048576).toFixed(size ? 2 : 0)} MiB`}
                  />
                </td>
              </tr>
            ))}
          </tbody>
        ))}
      </table>
      {children}
      <p className={styles.note}>
        {size
          ? "Includes minified JavaScript and any Wasm, worker scripts and data files."
          : "Sorted by peak memory increase at 500k rows. Includes setup and queries in the Chromium renderer."}
      </p>
      {size ? (
        <p className={styles.source}>Production builds · esbuild · gzip level 9</p>
      ) : (
        <RecordedSource />
      )}
      <div className={styles.foot}>
        <Link href="/benchmarks">Full benchmark suite →</Link>
        {size ? (
          <details>
            <summary>Included files</summary>
            <p>
              We bundle each engine separately. Minnow includes its OPFS storage adapter. The
              comparison excludes the site, test data and benchmark code, including the JavaScript
              queries for IndexedDB.
            </p>
            {visible.map(({ id, name, bundle }) => (
              <div key={id}>
                <h4>{name}</h4>
                {id === "indexeddb" && (
                  <div>The browser provides the API. No library download.</div>
                )}
                {id === "turso" && (
                  <div>The JavaScript bundle includes the Wasm module and worker.</div>
                )}
                {bundle.assets.map((asset) => (
                  <div key={asset.name}>
                    {asset.name} · {(asset.gzipBytes / 1024).toFixed(1)} KiB
                  </div>
                ))}
              </div>
            ))}
          </details>
        ) : (
          <details>
            <summary>Memory method</summary>
            <p>
              Each run starts in a fresh Chromium instance on a blank page. We sample the resident
              set size (RSS) of the renderer about every {recorded.sampleIntervalMs} ms and subtract
              its starting value from the highest sample. Each bar shows the mean of {recorded.runs}{" "}
              such increases.
            </p>
            <p>
              This includes the worker, Wasm memory, data generation, database setup, queries,
              result checks and cleanup. It excludes other browser processes. Short spikes can fall
              between samples. Memory use varies by browser and device.
            </p>
          </details>
        )}
      </div>
    </>
  );
}
