"use client";

import { useEffect, useState } from "react";
import type { MinnowDatabaseClient } from "@minnowdb/core/client";
import { defaultQuery } from "./queries";
import { monthlySales } from "./sales";
import styles from "./sales-chart.module.css";

interface Measurement {
  months: ReturnType<typeof monthlySales>;
  elapsed: number;
}

function duration(ms: number) {
  return `${ms < 0.1 ? "<0.1" : ms.toFixed(1)} ms`;
}

export function SalesChart({ client }: { client: MinnowDatabaseClient }) {
  const [result, setResult] = useState<Measurement>();
  const [failed, setFailed] = useState(false);
  const [running, setRunning] = useState(true);
  const [selected, select] = useState<number>();

  useEffect(() => {
    if (!running) return;
    const controller = new AbortController();
    const { signal } = controller;
    async function measure() {
      const start = performance.now();
      const report = await client.query(defaultQuery);
      const elapsed = performance.now() - start;
      if (signal.aborted) return;
      setResult({ months: monthlySales(report.rows()), elapsed });
      select(undefined);
      setFailed(false);
    }
    void measure()
      .catch(() => {
        if (!signal.aborted) setFailed(true);
      })
      .finally(() => {
        if (!signal.aborted) setRunning(false);
      });
    return () => {
      controller.abort();
    };
  }, [client, running]);

  const months = result?.months ?? [];
  const index = Math.min(selected ?? months.length - 1, months.length - 1);
  const current = months[index];
  const max = Math.max(1, ...months.map((month) => month.revenue));
  const orders = months.reduce((sum, month) => sum + month.orders, 0);

  return (
    <section aria-label="Monthly revenue query">
      <div className={styles.measurement}>
        <div>
          <div role="status">
            {failed ? (
              <p>
                Could not read orders. Check the tables or rebuild the sample data in the console.
              </p>
            ) : result ? (
              <>
                <strong>{duration(result.elapsed)}</strong>
                <p>{orders.toLocaleString("en-US")} completed orders grouped by month</p>
              </>
            ) : (
              "Timing the monthly report…"
            )}
          </div>
          <button type="button" disabled={running} onClick={() => setRunning(true)}>
            <svg
              width="15"
              height="15"
              viewBox="0 0 16 16"
              fill="none"
              stroke="currentColor"
              strokeWidth="1.5"
              aria-hidden="true"
            >
              <path d="M14 7a6 6 0 1 0-1 4M14 2v5H9" />
            </svg>
            {running ? "Measuring…" : "Time it again"}
          </button>
        </div>
        {current && !failed ? (
          <figure>
            <figcaption>
              Monthly revenue
              <span>
                {current.label} ·{" "}
                {current.revenue.toLocaleString("en-US", { maximumFractionDigits: 2 })}
              </span>
            </figcaption>
            <div className={styles.bars}>
              {months.map((month, i) => (
                <span
                  key={month.label}
                  data-active={i === index}
                  style={{ height: `${String((100 * month.revenue) / max)}%` }}
                />
              ))}
              <input
                type="range"
                aria-label="Revenue by month"
                min={0}
                max={months.length - 1}
                value={index}
                aria-valuetext={`${current.label}, ${String(current.revenue)}`}
                onChange={(event) => select(event.currentTarget.valueAsNumber)}
                onPointerMove={(event) => {
                  if (event.pointerType !== "mouse") return;
                  const rect = event.currentTarget.getBoundingClientRect();
                  select(Math.floor(((event.clientX - rect.left) * months.length) / rect.width));
                }}
              />
            </div>
          </figure>
        ) : null}
      </div>
    </section>
  );
}
