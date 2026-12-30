"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import type { MinnowDatabaseClient } from "@minnowdb/core/client";
import { defaultQuery } from "./queries";
import { monthlySales } from "./sales";
import styles from "./sales-chart.module.css";

type ChannelFilter = "all" | "online" | "in_store" | "pickup";

const CHANNELS: ReadonlyArray<{ id: ChannelFilter; label: string }> = [
  { id: "all", label: "All channels" },
  { id: "online", label: "Online" },
  { id: "in_store", label: "In-store" },
  { id: "pickup", label: "Pickup" },
];

const CHANNEL_QUERY = `SELECT DATE_TRUNC('month', placed_at) AS month,
       COUNT(*) AS orders,
       ROUND(SUM(total)::NUMERIC, 2) AS revenue,
       ROUND(AVG(total)::NUMERIC, 2) AS average_basket
FROM orders
WHERE status = 'completed' AND channel = $1
GROUP BY DATE_TRUNC('month', placed_at)
ORDER BY month DESC`;

const STREAM_BATCH_SIZE = 250;
const BURST_BATCH_SIZE = 500;
const STREAM_INTERVAL_MS = 350;
const PAYMENT_METHODS = ["card", "apple_pay", "cash"] as const;
const STREAM_CHANNELS = ["online", "in_store", "pickup"] as const;

interface Measurement {
  months: ReturnType<typeof monthlySales>;
  elapsed: number;
  version: number;
}

function duration(ms: number) {
  return `${ms < 0.1 ? "<0.1" : ms.toFixed(1)} ms`;
}

function compactCurrency(value: number) {
  if (value >= 1_000_000) return `$${(value / 1_000_000).toFixed(2)}M`;
  if (value >= 1_000) return `$${(value / 1_000).toFixed(1)}k`;
  return `$${value.toFixed(2)}`;
}

function buildOrderBatch(startId: number, count: number, channel: ChannelFilter, tick: number) {
  const rows = new Array<Record<string, number | string | null>>(count);
  for (let i = 0; i < count; i += 1) {
    const id = startId + i;
    const pickedChannel =
      channel === "all"
        ? (STREAM_CHANNELS[(id + tick) % STREAM_CHANNELS.length] ?? "online")
        : channel;
    // Concentrate live traffic across 2025 (weighted toward recent months) so chart growth pops.
    const monthOffset = (i * 7 + tick) % 12;
    const month = String(monthOffset + 1).padStart(2, "0");
    const day = String(((id * 13) % 28) + 1).padStart(2, "0");
    const hour = String((id * 5) % 24).padStart(2, "0");
    const subtotal = Number((18 + ((id * 29) % 145) + (id % 100) / 100).toFixed(2));
    const tax = Number((subtotal * 0.08).toFixed(2));
    const total = Number((subtotal + tax).toFixed(2));
    rows[i] = {
      order_id: id,
      customer_id: (id % 500) + 1,
      store_id: (id % 9) + 1,
      employee_id: pickedChannel === "in_store" ? (id % 7) + 1 : null,
      channel: pickedChannel,
      status: "completed",
      payment_method: PAYMENT_METHODS[id % PAYMENT_METHODS.length] ?? "card",
      item_count: (id % 4) + 1,
      subtotal,
      discount: 0,
      tax,
      shipping: 0,
      total,
      placed_at: `2025-${month}-${day}T${hour}:15:00.000Z`,
    };
  }
  return rows;
}

export function SalesChart({ client }: { client: MinnowDatabaseClient }) {
  const [channel, setChannel] = useState<ChannelFilter>("all");
  const [result, setResult] = useState<Measurement>();
  const [failed, setFailed] = useState(false);
  const [selected, select] = useState<number>();
  const [streaming, setStreaming] = useState(false);
  const [writing, setWriting] = useState(false);
  const [addedRows, setAddedRows] = useState(0);
  const [lastWriteMs, setLastWriteMs] = useState<number>();

  const nextOrderId = useRef<number | null>(null);
  const tickRef = useRef(0);
  const writeFinishedAt = useRef<number | null>(null);
  const inFlightWrite = useRef(false);

  // Reset nextOrderId if the database client instance is replaced (e.g., dataset size change).
  useEffect(() => {
    nextOrderId.current = null;
    setAddedRows(0);
    setLastWriteMs(undefined);
    setStreaming(false);
  }, [client]);

  // Real reactive liveQuery() over the shared worker database. Updates automatically when
  // filters change, live orders stream in, or the visitor runs SQL/TS writes below.
  useEffect(() => {
    let active = true;
    const queryStartedAt = performance.now();
    const sql = channel === "all" ? defaultQuery : CHANNEL_QUERY;
    const params = channel === "all" ? [] : [channel];
    const store = client.liveQuery<Record<string, unknown>>(sql, params);

    const applySnapshot = () => {
      if (!active) return;
      const snap = store.getSnapshot();
      if (snap.status === "ready") {
        const now = performance.now();
        const baseline = writeFinishedAt.current ?? queryStartedAt;
        writeFinishedAt.current = null;
        const elapsed = Math.max(0.1, now - baseline);
        setResult({
          months: monthlySales(snap.rows),
          elapsed,
          version: snap.version,
        });
        setFailed(false);
      } else if (snap.status === "error") {
        setFailed(true);
      }
    };

    const unsubscribe = store.subscribe(applySnapshot);
    applySnapshot();

    return () => {
      active = false;
      unsubscribe();
      void store.close().catch(() => undefined);
    };
  }, [client, channel]);

  const insertBatch = useCallback(
    async (count: number) => {
      if (inFlightWrite.current) return;
      inFlightWrite.current = true;
      setWriting(true);
      try {
        if (nextOrderId.current === null) {
          const res = await client.query<{ max_id: number }>(
            `SELECT COALESCE(MAX(order_id), 0) AS max_id FROM orders`,
          );
          nextOrderId.current = (res.rows()[0]?.max_id ?? 0) + 1;
        }
        const startId = nextOrderId.current;
        nextOrderId.current = startId + count;
        tickRef.current += 1;
        const batch = buildOrderBatch(startId, count, channel, tickRef.current);

        const t0 = performance.now();
        await client.insert("orders", batch);
        const done = performance.now();
        writeFinishedAt.current = done;
        setLastWriteMs(done - t0);
        setAddedRows((prev) => prev + count);
      } catch {
        setStreaming(false);
      } finally {
        inFlightWrite.current = false;
        setWriting(false);
      }
    },
    [client, channel],
  );

  useEffect(() => {
    if (!streaming) return;
    const controller = new AbortController();
    const isActive = (): boolean => !controller.signal.aborted;
    let timer: number | undefined;
    const step = async () => {
      if (!isActive()) return;
      await insertBatch(STREAM_BATCH_SIZE);
      if (isActive()) {
        timer = window.setTimeout(() => {
          void step();
        }, STREAM_INTERVAL_MS);
      }
    };
    void step();
    return () => {
      controller.abort();
      if (timer !== undefined) window.clearTimeout(timer);
    };
  }, [streaming, insertBatch]);

  const months = result?.months ?? [];
  const index = Math.min(selected ?? months.length - 1, Math.max(0, months.length - 1));
  const current = months[index];
  const max = Math.max(1, ...months.map((month) => month.revenue));
  const orders = months.reduce((sum, month) => sum + month.orders, 0);
  const totalRevenue = months.reduce((sum, month) => sum + month.revenue, 0);

  return (
    <section aria-label="Monthly revenue query">
      <div className={styles.measurement}>
        <div className={styles.summary}>
          <div className={styles.badgeRow}>
            <span className={styles.liveBadge} data-streaming={streaming}>
              <i aria-hidden="true" />
              Live SQL query
            </span>
            {addedRows > 0 && lastWriteMs !== undefined ? (
              <span className={styles.writeMeta}>
                +{addedRows.toLocaleString("en-US")} inserted · {duration(lastWriteMs)} write
              </span>
            ) : null}
          </div>
          <div role="status">
            {failed ? (
              <p>
                Could not read orders. Check the tables or rebuild the sample data in the console.
              </p>
            ) : result ? (
              <>
                <strong>{duration(result.elapsed)}</strong>
                <p>
                  {orders.toLocaleString("en-US")} completed orders ·{" "}
                  {compactCurrency(totalRevenue)} grouped live by month
                </p>
              </>
            ) : (
              "Subscribing to live monthly report…"
            )}
          </div>
          <div className={styles.controlsRow}>
            <button
              type="button"
              className={styles.streamButton}
              aria-pressed={streaming}
              disabled={failed}
              onClick={() => setStreaming((prev) => !prev)}
            >
              {streaming ? "Pause live stream" : "Stream live orders"}
            </button>
            <button
              type="button"
              className={styles.burstButton}
              disabled={failed || writing}
              onClick={() => {
                void insertBatch(BURST_BATCH_SIZE);
              }}
            >
              +{BURST_BATCH_SIZE} orders
            </button>
          </div>
        </div>
        <div className={styles.chartPane}>
          <div className={styles.channels} role="group" aria-label="Filter by channel">
            {CHANNELS.map((item) => (
              <button
                key={item.id}
                type="button"
                aria-pressed={channel === item.id}
                onClick={() => {
                  setChannel(item.id);
                  select(undefined);
                }}
              >
                {item.label}
              </button>
            ))}
          </div>
          {current && !failed ? (
            <figure>
              <figcaption>
                Monthly revenue
                <span>
                  {current.label} · $
                  {current.revenue.toLocaleString("en-US", { maximumFractionDigits: 2 })} (
                  {current.orders.toLocaleString("en-US")} orders)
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
                  max={Math.max(0, months.length - 1)}
                  value={index}
                  aria-valuetext={`${current.label}, ${String(current.revenue)}`}
                  onChange={(event) => select(event.currentTarget.valueAsNumber)}
                  onPointerMove={(event) => {
                    if (event.pointerType !== "mouse") return;
                    const rect = event.currentTarget.getBoundingClientRect();
                    select(
                      Math.min(
                        months.length - 1,
                        Math.max(
                          0,
                          Math.floor(((event.clientX - rect.left) * months.length) / rect.width),
                        ),
                      ),
                    );
                  }}
                />
              </div>
            </figure>
          ) : null}
        </div>
      </div>
    </section>
  );
}
