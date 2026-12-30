import { expect, it } from "vitest";
import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { retailBatches, retailDefinition } from "@/lib/dataset/retail";
import { defaultQuery } from "./queries";
import { monthlySales } from "./sales";

it("plots the actual monthly revenue query in calendar order and counts completed orders", async () => {
  const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
  try {
    await database.migrate(retailDefinition);
    let completed = 0;
    for (const batch of retailBatches({ scale: 0.01 })) {
      if (batch.table === "orders") {
        completed += batch.rows.filter((row) => row.status === "completed").length;
      }
      await database.insert(batch.table, batch.rows);
    }
    const months = monthlySales((await database.query(defaultQuery)).rows());
    expect(months).toHaveLength(36);
    expect(months[0]?.label).toBe("Jan 2023");
    expect(months.at(-1)?.label).toBe("Dec 2025");
    expect(months.every(({ revenue }) => revenue > 0)).toBe(true);
    expect(months.reduce((sum, month) => sum + month.orders, 0)).toBe(completed);
  } finally {
    await database.close();
  }
});
