const month = new Intl.DateTimeFormat("en-US", {
  month: "short",
  year: "numeric",
  timeZone: "UTC",
});

/** The console shows newest first. The chart reads left to right, starting with the oldest. */
export function monthlySales(rows: ReadonlyArray<Record<string, unknown>>) {
  return rows
    .map((row) => ({
      label: month.format(new Date(String(row.month))),
      orders: Number(row.orders),
      revenue: Number(row.revenue),
    }))
    .reverse();
}
