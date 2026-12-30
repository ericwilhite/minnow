"use client";

import Link from "next/link";
import { useEffect, useRef, useState } from "react";
import {
  chartRows,
  homeEngines,
  homeQueries,
  homeRunOrder,
  homeSizes,
  queryReading,
  type HomeEngine,
  type HomeQuery,
  type HomeResult,
  type HomeResults,
  type HomeSize,
} from "@/bench/home-reads";
import type { WorkProgress } from "@/bench/protocol";
import { ChartBar } from "./chart-bar";
import { LocalRun, type RunOptions } from "./local-run";
import { RecordedSource, ResourceChart } from "./resource-chart";
import { metrics, rankDatabases, type Metric } from "./ranking";
import recorded from "./recorded.json";
import styles from "./comparison.module.css";

async function measure(
  engine: HomeEngine,
  size: HomeSize,
  signal: AbortSignal,
  update: (value: WorkProgress) => void,
) {
  const { BenchWorker, removeHomePglite } = await import("@/bench/worker-client");
  signal.throwIfAborted();
  const worker = new BenchWorker();
  // A failed download in a nested Wasm worker can leave the outer worker waiting forever.
  // Allow normal cancellation to remove its temporary database before forcing a stop.
  const timeout = () =>
    worker.terminate("No response from the database worker. Check your connection and retry.");
  let timer = window.setTimeout(timeout, 90_000);
  const task = worker.start<HomeResult>("homeReads", { engine, size }, (progress) => {
    if (signal.aborted) return;
    window.clearTimeout(timer);
    timer = window.setTimeout(timeout, 90_000);
    update(progress);
  });
  const cancel = () => {
    worker.cancel(task.requestId);
    window.clearTimeout(timer);
    // PGlite waits two seconds for a pending flush before closing the read session.
    timer = window.setTimeout(timeout, engine === "pglite" ? 8000 : 3000);
  };
  signal.addEventListener("abort", cancel);
  try {
    return await task.result;
  } finally {
    window.clearTimeout(timer);
    signal.removeEventListener("abort", cancel);
    worker.terminate();
    // This second deletion is best effort. Preserve the result or the original error.
    if (engine === "pglite") await removeHomePglite().catch(() => undefined);
  }
}

const { samples } = recorded.results.large.minnow;
function requestedEngines(options: RunOptions) {
  return homeRunOrder.filter(({ id }) => (id === "pglite" ? options.includePglite : true));
}

export function Comparison() {
  const [metric, setMetric] = useState<Metric>("Query time");
  const controller = useRef<AbortController | null>(null);
  const [local, setLocal] = useState<HomeResults>();
  const [options, setOptions] = useState<RunOptions>({
    size: "small",
    includePglite: false,
  });
  const [showLocal, setShowLocal] = useState(false);
  const [selected, select] = useState<HomeQuery>("q4");
  const [current, setCurrent] = useState<HomeEngine>();
  const [progress, setProgress] = useState("");
  const [stopping, setStopping] = useState(false);

  useEffect(() => () => controller.current?.abort(), []);

  // Only a click should load the database drivers. Finish cleanup before starting the next one.
  async function start(next: RunOptions) {
    setOptions(next);
    const active = new AbortController();
    controller.current = active;
    setLocal({});
    setShowLocal(true);
    setMetric("Query time");
    const cancelled = () => active.signal.aborted;
    for (const { id, name } of requestedEngines(next)) {
      if (cancelled()) break;
      setCurrent(id);
      setProgress(`Starting ${name}…`);
      try {
        const result = await measure(
          id,
          next.size,
          active.signal,
          ({ phase, completed, total, message }) => {
            if (phase === "waiting") {
              setProgress(`${message} · ${name}`);
              return;
            }
            setProgress(
              phase === "loading"
                ? `Loading ${name} · ${String(Math.round((completed / total) * 100))}%`
                : `Measuring ${name}…`,
            );
          },
        );
        if (!active.signal.aborted) setLocal((prev) => ({ ...prev, [id]: result }));
      } catch (error) {
        if (!active.signal.aborted)
          setLocal((prev) => ({
            ...prev,
            [id]: { error: error instanceof Error ? error.message : "Engine unavailable" },
          }));
      }
    }
    controller.current = null;
    setCurrent(undefined);
    setProgress(active.signal.aborted ? "Comparison stopped." : "");
    setStopping(false);
  }

  const localSize = homeSizes.find(({ id }) => id === options.size) ?? homeSizes[0];
  const series = showLocal ? [localSize] : homeSizes;
  const results: HomeResults[] = series.map(({ id }) =>
    showLocal && local ? local : recorded.results[id],
  );
  const requested = showLocal ? requestedEngines(options) : homeEngines;
  const localLarge = showLocal && options.size === "large";
  const visible = rankDatabases(metric, localLarge ? local : recorded.results.large, requested);
  const charts = homeQueries.map((query) => ({
    ...query,
    rows: chartRows(results, query.id, { engines: visible }),
  }));
  const readings =
    showLocal && local
      ? requested.flatMap(({ id, name }) =>
          homeQueries.map((query) => ({ name, ...queryReading(local[id], query.id) })),
        )
      : [];
  const errors = readings.flatMap(({ name, error }) => (error ? [`${name} · ${error}`] : []));
  const count = readings.length;
  const incomplete = readings.some(({ ms }) => ms === undefined);
  const status = stopping
    ? "Stopping…"
    : progress ||
      (incomplete ? "Some timings unavailable" : `All ${String(count)} results verified`);

  return (
    <section className={styles.comparison} aria-label="Browser benchmark" data-panel="">
      <header>
        <div className={styles.views}>
          <div className={styles.metrics} role="group" aria-label="Compare measurements">
            {metrics.map((name) => (
              <button
                type="button"
                key={name}
                onClick={() => setMetric(name)}
                aria-pressed={metric === name}
              >
                {name}
              </button>
            ))}
          </div>
        </div>
        <div className={styles.controls}>
          {current ? (
            <>
              <span role="status">{status}</span>
              <button
                type="button"
                disabled={stopping}
                onClick={() => {
                  setStopping(true);
                  controller.current?.abort();
                }}
              >
                Stop
              </button>
            </>
          ) : (
            <>
              {local && (
                <button
                  type="button"
                  className={styles.toggle}
                  onClick={() => {
                    setShowLocal(!showLocal);
                    setMetric("Query time");
                  }}
                >
                  {showLocal ? "Show recorded results" : "Show my results"}
                </button>
              )}
              <LocalRun
                label={
                  metric !== "Query time"
                    ? "Run queries locally"
                    : local
                      ? "Run again"
                      : "Download and run locally"
                }
                start={(next) => void start(next)}
              />
            </>
          )}
        </div>
      </header>
      {metric !== "Query time" ? (
        <ResourceChart metric={metric} visible={visible} />
      ) : (
        <>
          <div className={styles.selector} role="group" aria-label="Choose a query">
            {homeQueries.map(({ id, label }) => (
              <button
                key={id}
                type="button"
                aria-pressed={id === selected}
                onClick={() => select(id)}
              >
                {label}
              </button>
            ))}
          </div>
          <table id="benchmark-table" aria-label={metric}>
            <thead>
              <tr>
                <th scope="col">Database</th>
                {!showLocal && (
                  <th scope="col" className={styles.count}>
                    Rows
                  </th>
                )}
                {charts.map(({ label, id }) => (
                  <th scope="col" key={id} data-selected={selected === id}>
                    {label}
                  </th>
                ))}
              </tr>
            </thead>
            {visible.map(({ id, name }, index) => {
              const result = results[0]?.[id];
              const skipped = showLocal && !requested.some((engine) => engine.id === id);
              const version =
                result && "version" in result
                  ? result.version
                  : skipped
                    ? "Skipped"
                    : id === current
                      ? "Running…"
                      : result
                        ? "Unavailable"
                        : current
                          ? "Waiting"
                          : "Stopped";
              return (
                <tbody key={id} data-engine={id}>
                  {series.map((size, position) => (
                    <tr key={size.id}>
                      {position === 0 && (
                        <th scope="rowgroup" rowSpan={series.length}>
                          {name}
                          <small>{version}</small>
                        </th>
                      )}
                      {!showLocal && <td className={styles.count}>{size.rows / 1000}k</td>}
                      {charts.map((chart) => {
                        const row = chart.rows[position]?.[index];
                        if (!row) return null;
                        const value = row.value;
                        return (
                          <td key={chart.id} data-selected={selected === chart.id}>
                            {value === undefined ? (
                              <span className={styles.empty}>
                                {row.error ? "Unavailable" : "—"}
                              </span>
                            ) : (
                              <ChartBar
                                value={`${value < 0.05 ? "<0.1" : value.toFixed(1)} ms`}
                                percent={row.percent}
                              />
                            )}
                          </td>
                        );
                      })}
                    </tr>
                  ))}
                </tbody>
              );
            })}
          </table>
          <p className={styles.note}>
            {showLocal && !localLarge
              ? "Ordered by recorded total query time at 500k rows."
              : "Sorted by total time for all three queries at 500k rows."}{" "}
            Each query has its own scale. Shorter bars are faster.
          </p>
          {showLocal ? (
            <p className={styles.source}>
              Your browser · {localSize.rows.toLocaleString("en-US")} rows · One timed run after
              warm-up
              {!current && (
                <>
                  {" "}
                  · <span role="status">{status}</span>
                </>
              )}
            </p>
          ) : (
            <RecordedSource />
          )}
          <div className={styles.foot}>
            <Link href="/benchmarks">Full benchmark suite →</Link>
            <details>
              <summary>SQL and method</summary>
              <p>
                The large dataset has 100,000 orders, 300,000 line items, 60,000 payments, 20,000
                customers and 20,000 products. The small dataset has one tenth as many rows in each
                table. Both use primary keys only.
              </p>
              <p>
                We start a fresh browser for each of {recorded.runs} runs per database and size.
                After warm-up, we time {samples} batches per query and take the median time per
                execution. The bars show the mean of those medians. Local runs time each query once
                after warm-up. We exclude setup and preparation. A result only gets a bar if it
                matches an independent JavaScript calculation.
              </p>
              <p>
                All four SQL engines run the statements below. Minnow and PGlite use IndexedDB with
                relaxed durability for reads. SQLite and DuckDB use OPFS. Each worker removes its
                temporary database when it finishes. We recorded the example in headless{" "}
                {recorded.browser}.
              </p>
              {homeQueries.map(({ id, description, label }) => {
                const sql = recorded.sql[id];
                return (
                  <div key={id}>
                    <h4>{label}</h4>
                    <p>{description}</p>
                    {sql ? (
                      <pre>
                        <code>{sql}</code>
                      </pre>
                    ) : null}
                  </div>
                );
              })}
            </details>
          </div>
          {errors.length > 0 ? (
            <details className={styles.errors}>
              <summary>Why some timings are unavailable</summary>
              {[...new Set(errors)].map((error) => (
                <p key={error}>{error}</p>
              ))}
            </details>
          ) : null}
        </>
      )}
    </section>
  );
}
