/**
 * Memory classification of inserts, RETURNING, MERGE and VALUES beside parked cursors.
 * Law, defects and limits: cursor-caller-wait-memory.test.ts, whose fixtures these share.
 */
import { describe, expect, it } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { Governor } from "../memory/governor.js";
import { classifyError } from "../owner/classify-error.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { openOwner } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";
import {
  MiB,
  QUICK_MS,
  TRANSIENT,
  DETERMINISTIC,
  parkRest,
  timed,
  useMemoryWaitHarness,
} from "./cursor-caller-wait.test-support.js";

useMemoryWaitHarness();

describe("projection expression memory classification and warm-cache eviction", () => {
  it("parked-cursor inserts use exact cell byte floors across UTF-8, json, jsonb, and text[]", async () => {
    const t = table("t", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
    const u = table(
      "u",
      {
        id: column.integer(),
        txt: column.text().nullable(),
        j: column.json().nullable(),
        jb: column.jsonb().nullable(),
        arr: column.array("text").nullable(),
      },
      { primaryKey: ["id"] },
    );
    const backend = new MemoryBackend();
    {
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      writer.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      await db.migrate(schema([t, u]));
      for (let i = 0; i < 20; i += 4) {
        await db.insert(
          "t",
          Array.from({ length: 4 }, (_, j) => ({ id: i + j + 1, body: "x".repeat(1 * MiB) })),
        );
      }
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await writer.close();
    }

    const cases = [
      {
        name: "16 MiB multibyte UTF-8 text",
        row: { id: 1, txt: "界".repeat(Math.floor((16 * MiB) / 3)), j: null, jb: null, arr: null },
        deterministic: false,
      },
      {
        name: "4 MiB jsonb",
        row: {
          id: 2,
          txt: null,
          j: null,
          jb: JSON.stringify({ p: "a".repeat(4 * MiB) }),
          arr: null,
        },
        deterministic: false,
      },
      {
        name: "5 MiB json",
        row: {
          id: 3,
          txt: null,
          j: JSON.stringify({ p: "a".repeat(5 * MiB) }),
          jb: null,
          arr: null,
        },
        deterministic: false,
      },
      {
        name: "12 MiB text[]",
        row: {
          id: 4,
          txt: null,
          j: null,
          jb: null,
          arr: Array.from({ length: 12 }, () => "a".repeat(1 * MiB)),
        },
        deterministic: false,
      },
      {
        // 20 MiB × 3 = 60 MiB > 55.6 MiB usable cap (pins the 3× write floor: a 2× floor would be 40 MiB).
        name: "20 MiB text exceeds 3x floor",
        row: { id: 5, txt: "a".repeat(20 * MiB), j: null, jb: null, arr: null },
        deterministic: true,
      },
    ];

    const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    owner.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      // 1 parked cursor leaves room for metadata admission so every case reaches BatchInputSource
      // and tests exactCellPayloadBytes + the 3x single-row floor directly.
      const it = db.cursor("SELECT id, body FROM t", [], { frameRows: 10 })[Symbol.asyncIterator]();
      const refusedFeasible: typeof cases = [];
      try {
        await it.next();
        await new Promise((r) => setTimeout(r, 100));
        for (const c of cases) {
          const res = await timed(c.name, db.insert("u", [c.row]));
          if (c.deterministic) {
            expect(res.error, c.name).toMatchObject(DETERMINISTIC);
            expect(classifyError(res.error).retryable, c.name).toBe(false);
          } else if (res.error !== null) {
            expect(res.error, c.name).toMatchObject(TRANSIENT);
            expect(classifyError(res.error).retryable, c.name).toBe(true);
            refusedFeasible.push(c);
          }
        }
        // At least the 16 MiB UTF-8 case must have hit parked-cursor contention directly.
        expect(refusedFeasible.length).toBeGreaterThan(0);
      } finally {
        await it.return?.();
      }
      for (const c of refusedFeasible) {
        await db.insert("u", [c.row]);
      }
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }
  });

  it("UPDATE ... RETURNING under tight cap never hangs, succeeds cleanly when feasible after idle flush, and never flips after overCap:true", async () => {
    const previousStall = Governor.stallAfterMs;
    Governor.stallAfterMs = null;
    try {
      const t = table(
        "t",
        { id: column.integer(), n: column.integer(), body: column.text() },
        { primaryKey: ["id"] },
      );
      const u = table(
        "u",
        { id: column.integer(), v: column.integer(), body: column.text() },
        { primaryKey: ["id"] },
      );
      const s = schema([t, u]);
      const sql =
        "UPDATE t SET n = n + 1 WHERE length(body || body) + length(body || body || body) > 0 RETURNING id, length(body || body)";

      // 1536 KiB fits cleanly once idle writer forecasts/memtables are reclaimed.
      {
        const backend = new MemoryBackend();
        const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
        const ch = new MessageChannel();
        owner.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        try {
          const pad = "x".repeat(1536 * 1024);
          await db.migrate(s);
          await db.insert("t", [
            { id: 1, n: 0, body: pad },
            { id: 2, n: 0, body: pad },
            { id: 3, n: 0, body: pad },
          ]);
          await db.execute("INSERT INTO u SELECT id, 1, body FROM t");
          await db.execute(
            "INSERT INTO u SELECT id, 1, body FROM t ON CONFLICT (id) DO UPDATE SET v = excluded.v + 1",
          );
          for (let attempt = 1; attempt <= 2; attempt++) {
            const label = `64M 1536K attempt #${String(attempt)}`;
            const res = await timed(label, db.execute(sql));
            expect(res.ms, label).toBeLessThan(QUICK_MS);
            expect(res.error, label).toBeNull();
          }
        } finally {
          proto.close();
          ch.port1.close();
          ch.port2.close();
          const closeStart = Date.now();
          await owner.close();
          expect(Date.now() - closeStart).toBeLessThan(QUICK_MS);
        }
      }

      // 2048 KiB after 5-step preamble now succeeds 3/3 after fixing reclaimRoom double-subtraction,
      // and 2560 KiB genuinely exceeds the 64 MiB cap: never hangs in commit growth and every
      // subsequent retry after overCap:true fails the same way (never flips to OK).
      for (const [kb, shouldFit] of [
        [2048, true],
        [2560, false],
      ] as const) {
        const backend = new MemoryBackend();
        const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
        const ch = new MessageChannel();
        owner.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        try {
          const pad = "x".repeat(kb * 1024);
          await db.migrate(s);
          await db.insert("t", [
            { id: 1, n: 0, body: pad },
            { id: 2, n: 0, body: pad },
            { id: 3, n: 0, body: pad },
          ]);
          await db.execute("INSERT INTO u SELECT id, 1, body FROM t");
          await db.execute(
            "INSERT INTO u SELECT id, 1, body FROM t ON CONFLICT (id) DO UPDATE SET v = excluded.v + 1",
          );
          for (let attempt = 1; attempt <= 3; attempt++) {
            const label = `64M ${String(kb)}K attempt #${String(attempt)}`;
            const res = await timed(label, db.execute(sql));
            expect(res.ms, label).toBeLessThan(QUICK_MS);
            if (shouldFit) {
              expect(res.error, label).toBeNull();
            } else {
              expect(res.error, label).toMatchObject(DETERMINISTIC);
              expect(classifyError(res.error).retryable, label).toBe(false);
            }
          }
        } finally {
          proto.close();
          ch.port1.close();
          ch.port2.close();
          const closeStart = Date.now();
          await owner.close();
          expect(Date.now() - closeStart).toBeLessThan(QUICK_MS);
        }
      }

      // Single-table 1600K & 1856K loops: 4/4 succeed with zero DET->OK flips or commit hangs.
      const f = table(
        "f",
        {
          id: column.integer(),
          n: column.integer(),
          note: column.text(),
          body: column.text(),
        },
        { primaryKey: ["id"] },
      );
      for (const kb of [1600, 1856]) {
        const backend = new MemoryBackend();
        const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
        const ch = new MessageChannel();
        owner.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        try {
          await db.migrate(schema([f]));
          const pad = "x".repeat(kb * 1024);
          for (let i = 1; i <= 3; i++) {
            await db.insert("f", [{ id: i, n: 0, note: "n", body: pad }]);
          }
          for (let attempt = 1; attempt <= 4; attempt++) {
            const label = `64M single-table ${String(kb)}K #${String(attempt)}`;
            const res = await timed(
              label,
              db.execute(
                "UPDATE f SET n = n + 1 WHERE length(body || body) + length(body || body || body) > 0 RETURNING id, length(body || body)",
              ),
            );
            expect(res.ms, label).toBeLessThan(QUICK_MS);
            expect(res.error, label).toBeNull();
          }
          const sumRes = await db.query("SELECT sum(n) AS total FROM f");
          expect([...sumRes]).toEqual([{ total: 12 }]);
        } finally {
          proto.close();
          ch.port1.close();
          ch.port2.close();
          const closeStart = Date.now();
          await owner.close();
          expect(Date.now() - closeStart).toBeLessThan(QUICK_MS);
        }
      }
    } finally {
      Governor.stallAfterMs = previousStall;
    }
  });

  it("classifies VALUES overflow, RETURNING/MERGE parked-cursor pool loans, and array string literals accurately", async () => {
    // 1. SQL INSERT ... VALUES overflow throws typed deterministic MemoryAdmissionError.
    {
      const t = table("t", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
      const owner = await openOwner({ backend: new MemoryBackend(), memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      owner.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        await db.migrate(schema([t]));
        for (const sql of [
          "INSERT INTO t VALUES (1, repeat('a', 67108864)) RETURNING id",
          "INSERT INTO t VALUES (1, repeat('a', 67108864))",
        ]) {
          const res = await timed(sql, db.execute(sql));
          expect(res.error, sql).toMatchObject(DETERMINISTIC);
          const classified = classifyError(res.error);
          expect(classified.kind, sql).toBe("sql");
          expect(classified.retryable, sql).toBe(false);
        }
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await owner.close();
      }
    }

    // 2. Disk-backed tables beside parked cursors.
    const backend = new MemoryBackend();
    const pad = table("pad", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
    const t = table(
      "t",
      { id: column.integer(), n: column.integer(), body: column.text() },
      { primaryKey: ["id"] },
    );
    const u = table(
      "u",
      {
        id: column.integer(),
        txt: column.text().nullable(),
        arr: column.array("bigint").nullable(),
        tarr: column.array("text").nullable(),
      },
      { primaryKey: ["id"] },
    );
    {
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      writer.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      await db.migrate(schema([pad, t, u]));
      for (let i = 0; i < 20; i += 4) {
        await db.insert(
          "pad",
          Array.from({ length: 4 }, (_, j) => ({ id: i + j + 1, body: "x".repeat(1 * MiB) })),
        );
      }
      await db.insert("t", [{ id: 1, n: 0, body: "a".repeat(1 * MiB) }]);
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await writer.close();
    }

    const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    owner.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      const cur1 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const cur2 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const c1 = cur1[Symbol.asyncIterator]();
      const c2 = cur2[Symbol.asyncIterator]();
      // A parked cursor holds only its own next step, so three make the pressure two once made.
      const cur3 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const c3 = cur3[Symbol.asyncIterator]();
      const bigintLit = `{${"1234567890123456789,".repeat(1_300_000)}0}`;
      const wsTextLit = `{${"   ".repeat(2_000_000)}a}`;
      try {
        await c1.next();
        await c2.next();
        await c3.next();
        await new Promise((r) => setTimeout(r, 100));

        const cases: Array<{ readonly name: string; readonly run: () => Promise<unknown> }> = [
          {
            name: "bigint[] literal",
            run: () => db.insert("u", [{ id: 10, txt: null, arr: bigintLit, tarr: null }]),
          },
          {
            name: "UPDATE..RETURNING 1+26",
            run: () =>
              db.execute(
                "UPDATE t SET n = n + 1 WHERE id = 1 RETURNING id, length(repeat(body, 1)) + length(repeat(body, 26)) AS big",
              ),
          },
          {
            name: "MERGE 1+18",
            run: () =>
              db.execute(
                "MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET n = t.n + length(repeat(t.body, 1)) + length(repeat(t.body, 18))",
              ),
          },
        ];
        // Parked cursors keep what they need, which leaves room for some of these at times. So the
        // rest is parked too, down to less than any of them needs.
        const { governor } = owner;
        if (!(governor instanceof Governor)) throw new Error("expected the owner's Governor");
        const unpark = await parkRest(governor, 4 * MiB);
        try {
          for (const c of cases) {
            const res = await timed(c.name, c.run());
            expect(res.error, c.name).toMatchObject(TRANSIENT);
            expect(classifyError(res.error).retryable, c.name).toBe(true);
          }
        } finally {
          unpark();
        }

        // Either succeed under contention or refuse transient (never overCap: true).
        for (const [name, run] of [
          [
            "UPDATE..RETURNING 1+18",
            () =>
              db.execute(
                "UPDATE t SET n = n + 1 WHERE id = 1 RETURNING id, length(repeat(body, 1)) + length(repeat(body, 18)) AS big",
              ),
          ],
          [
            "UPDATE..RETURNING 6+8+10",
            () =>
              db.execute(
                "UPDATE t SET n = n + 1 WHERE id = 1 RETURNING id, length(repeat(body, 6)) + length(repeat(body, 8)) + length(repeat(body, 10)) AS big",
              ),
          ],
          [
            "INSERT..RETURNING 4+5",
            () =>
              db.execute(
                "INSERT INTO u(id,txt) VALUES (2,repeat('a',524288)) RETURNING id,length(repeat(txt,4)) AS a,length(repeat(txt,5)) AS b",
              ),
          ],
          [
            "text[] ws literal",
            () => db.insert("u", [{ id: 11, txt: null, arr: null, tarr: wsTextLit }]),
          ],
        ] as const) {
          const res = await timed(name, run());
          if (res.error !== null) {
            expect(res.error, name).toMatchObject(TRANSIENT);
            expect(classifyError(res.error).retryable, name).toBe(true);
          }
        }
      } finally {
        await c1.return?.();
        await c2.return?.();
        await c3.return?.();
      }

      // Every refused operation succeeds once cursors close.
      await db.insert("u", [{ id: 10, txt: null, arr: bigintLit, tarr: null }]);
      await db.execute(
        "UPDATE t SET n = n + 1 WHERE id = 1 RETURNING id, length(repeat(body, 6)) + length(repeat(body, 8)) + length(repeat(body, 10)) AS big",
      );
      await db.execute(
        "UPDATE t SET n = n + 1 WHERE id = 1 RETURNING id, length(repeat(body, 1)) + length(repeat(body, 26)) AS big",
      );
      await db.execute(
        "UPDATE t SET n = n + 1 WHERE id = 1 RETURNING id, length(repeat(body, 1)) + length(repeat(body, 18)) AS big",
      );
      await db.execute(
        "MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET n = t.n + length(repeat(t.body, 1)) + length(repeat(t.body, 18))",
      );
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }
  });

  it("classifies VALUES/SpillIo/ResultSink/array literals and eliminates db.transaction() DET->OK flips", async () => {
    // 1. On a 64 MiB disk-backed database.
    const backend = new MemoryBackend();
    const pad = table("pad", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
    const u = table(
      "u",
      {
        id: column.integer(),
        txt: column.text().nullable(),
      },
      { primaryKey: ["id"] },
    );
    const u2 = table(
      "u2",
      {
        id: column.integer(),
        txt: column.text().nullable(),
        arr: column.array("bigint").nullable(),
        tarr: column.array("text").nullable(),
      },
      { primaryKey: ["id"] },
    );
    {
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      writer.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      await db.migrate(schema([pad, u, u2]));
      for (let i = 0; i < 20; i += 4) {
        await db.insert(
          "pad",
          Array.from({ length: 4 }, (_, j) => ({ id: i + j + 1, body: "x".repeat(1 * MiB) })),
        );
      }
      await db.insert("u", [{ id: 100, txt: "w".repeat(2 * MiB) }]);
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await writer.close();
    }

    const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    owner.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      // Idle 64 MiB INSERT ... RETURNING with 3 x 3 MiB output columns succeeds.
      {
        const res = await db.execute(
          "INSERT INTO u2(id, txt) VALUES (18, repeat('z', 3145728)) RETURNING id, txt AS b1, txt AS b2, txt AS b3",
        );
        const rows = [...res] as Array<{ id: number; b1: string; b2: string; b3: string }>;
        expect(rows).toHaveLength(1);
        expect(rows[0]?.id).toBe(18);
        expect(rows[0]?.b1.length).toBe(3 * MiB);
        expect(rows[0]?.b2.length).toBe(3 * MiB);
        expect(rows[0]?.b3.length).toBe(3 * MiB);
      }

      // Park two cursors holding ~36 MiB of the 64 MiB cap.
      const cur1 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const cur2 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const c1 = cur1[Symbol.asyncIterator]();
      const c2 = cur2[Symbol.asyncIterator]();
      // A parked cursor holds only its own next step, so three make the pressure two once made.
      const cur3 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const c3 = cur3[Symbol.asyncIterator]();
      try {
        await c1.next();
        await c2.next();
        await c3.next();
        await new Promise((r) => setTimeout(r, 100));

        // Cases that MUST refuse transient (never overCap: true) while parked and succeed once idle.
        const mustBeTransient: Array<{
          readonly name: string;
          readonly run: () => Promise<unknown>;
        }> = [
          {
            name: "VALUES 10M plain",
            run: () => db.execute("INSERT INTO u(id, txt) VALUES (1, repeat('a', 10485760))"),
          },
          {
            name: "VALUES 10M RETURNING",
            run: () =>
              db.execute("INSERT INTO u(id, txt) VALUES (2, repeat('a', 10485760)) RETURNING id"),
          },
          {
            name: "VALUES temp 30M expression",
            run: () =>
              db.execute("INSERT INTO u(id, txt) VALUES (3, length(repeat('a', 31457280))::text)"),
          },
          {
            name: "INSERT 3M RETURNING 4 cols",
            run: () =>
              db.execute(
                "INSERT INTO u(id, txt) VALUES (5, repeat('z', 3145728)) RETURNING id, txt AS b1, txt AS b2, txt AS b3, txt AS b4",
              ),
          },
          {
            name: "UPDATE 2M RETURNING 4 cols",
            run: () =>
              db.execute(
                "UPDATE u SET id = id WHERE id = 100 RETURNING id, txt AS b1, txt AS b2, txt AS b3, txt AS b4",
              ),
          },
        ];
        for (const c of mustBeTransient) {
          const res = await timed(c.name, c.run());
          expect(res.error, c.name).toMatchObject(TRANSIENT);
          expect(classifyError(res.error).retryable, c.name).toBe(true);
        }
      } finally {
        await c1.return?.();
        await c2.return?.();
        await c3.return?.();
      }

      // Every parked-refused statement succeeds once cursors close (run RETURNING checks before the
      // 10 MiB inserts grow table `u`'s merge forecast by 20 MiB).
      await db.execute(
        "INSERT INTO u(id, txt) VALUES (5, repeat('z', 3145728)) RETURNING id, txt AS b1, txt AS b2, txt AS b3, txt AS b4",
      );
      await db.execute(
        "UPDATE u SET id = id WHERE id = 100 RETURNING id, txt AS b1, txt AS b2, txt AS b3, txt AS b4",
      );
      await db.execute("INSERT INTO u(id, txt) VALUES (1, repeat('a', 10485760))");
      await db.execute("INSERT INTO u(id, txt) VALUES (2, repeat('a', 10485760)) RETURNING id");
      await db.execute("INSERT INTO u(id, txt) VALUES (3, length(repeat('a', 31457280))::text)");
      const row3 = [...(await db.query("SELECT txt FROM u WHERE id = 3"))] as Array<{
        txt: string;
      }>;
      expect(row3).toEqual([{ txt: "31457280" }]);

      // Succeed or refuse transient (NEVER overCap: true) while parked.
      const cur4 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const cur5 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const c4 = cur4[Symbol.asyncIterator]();
      const c5 = cur5[Symbol.asyncIterator]();
      const nullBigintLit = `{${"NULL,".repeat(2_400_000)}NULL}`;
      const nullTextLit = `{${"NULL,".repeat(2_400_000)}NULL}`;
      const nbspTextLit = `{${"\u00A0".repeat(2_000_000)}a}`;
      try {
        await c4.next();
        await c5.next();
        await new Promise((r) => setTimeout(r, 100));
        const okOrTransient: Array<{
          readonly name: string;
          readonly run: () => Promise<unknown>;
        }> = [
          {
            name: "INSERT 1M RETURNING 5 cols",
            run: () =>
              db.execute(
                "INSERT INTO u2(id, txt) VALUES (4, repeat('z', 1048576)) RETURNING id, txt AS b1, txt AS b2, txt AS b3, txt AS b4, txt AS b5",
              ),
          },
          {
            name: "bigint[] 2.4M NULLs",
            run: () => db.insert("u2", [{ id: 10, txt: null, arr: nullBigintLit, tarr: null }]),
          },
          {
            name: "text[] 2.4M NULLs",
            run: () => db.insert("u2", [{ id: 11, txt: null, arr: null, tarr: nullTextLit }]),
          },
          {
            name: "text[] 2M NBSP",
            run: () => db.insert("u2", [{ id: 12, txt: null, arr: null, tarr: nbspTextLit }]),
          },
        ];
        for (const c of okOrTransient) {
          const res = await timed(c.name, c.run());
          if (res.error !== null) {
            expect(res.error, c.name).toMatchObject(TRANSIENT);
            expect(classifyError(res.error).retryable, c.name).toBe(true);
          }
        }
      } finally {
        await c4.return?.();
        await c5.return?.();
      }
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }

    // 2. db.transaction() at 64 MiB 1728K & 2048K succeed 4/4 with zero DET->OK flips.
    const f = table(
      "f",
      {
        id: column.integer(),
        n: column.integer(),
        note: column.text(),
        body: column.text(),
      },
      { primaryKey: ["id"] },
    );
    const txUpdate =
      "UPDATE f SET n = n + 1 WHERE length(body || body) + length(body || body || body) > 0 RETURNING id, length(body || body)";
    for (const kb of [1728, 2048]) {
      const txOwner = await openOwner({ backend: new MemoryBackend(), memoryLimitBytes: 64 * MiB });
      const txCh = new MessageChannel();
      txOwner.accept(txCh.port2);
      const txProto = new ProtocolClient();
      await txProto.connect(txCh.port1);
      const txDb = new MinnowDatabaseClient(txProto, { ready: Promise.resolve() });
      try {
        await txDb.migrate(schema([f]));
        const bodyPad = "x".repeat(kb * 1024);
        for (let i = 1; i <= 3; i++) {
          await txDb.insert("f", [{ id: i, n: 0, note: "n", body: bodyPad }]);
        }
        for (let attempt = 1; attempt <= 4; attempt++) {
          const label = `tx 64M ${String(kb)}K #${String(attempt)}`;
          const res = await timed(
            label,
            txDb.transaction(async (tx) => {
              await tx.execute(txUpdate);
            }),
          );
          expect(res.ms, label).toBeLessThan(QUICK_MS);
          expect(res.error, label).toBeNull();
        }
        const sumRes = await txDb.query("SELECT sum(n) AS total FROM f");
        expect([...sumRes]).toEqual([{ total: 12 }]);
      } finally {
        txProto.close();
        txCh.port1.close();
        txCh.port2.close();
        const closeStart = Date.now();
        await txOwner.close();
        expect(Date.now() - closeStart).toBeLessThan(QUICK_MS);
      }
    }

    // 3. Clean-tx retry guard: nextval() fired in WHERE before 53200 must NOT retry/double-advance.
    {
      const seqOwner = await openOwner({
        backend: new MemoryBackend(),
        memoryLimitBytes: 64 * MiB,
      });
      const seqCh = new MessageChannel();
      seqOwner.accept(seqCh.port2);
      const seqProto = new ProtocolClient();
      await seqProto.connect(seqCh.port1);
      const seqDb = new MinnowDatabaseClient(seqProto, { ready: Promise.resolve() });
      try {
        await seqDb.migrate(schema([f]));
        await seqDb.execute("CREATE SEQUENCE s");
        const bodyPad = "x".repeat(2048 * 1024);
        for (let i = 1; i <= 3; i++) {
          await seqDb.insert("f", [{ id: i, n: 0, note: "n", body: bodyPad }]);
        }
        const res = await timed(
          "tx nextval in WHERE refusal",
          seqDb.transaction(async (tx) => {
            await tx.execute(
              "UPDATE f SET n = n + 1 WHERE nextval('s') > 0 AND length(body || body) + length(body || body || body) > 0 RETURNING id, length(body || body)",
            );
          }),
        );
        expect(res.error).toMatchObject(DETERMINISTIC);
        const after = [...(await seqDb.execute("SELECT nextval('s') AS v"))] as Array<{
          v: bigint;
        }>;
        expect(after).toEqual([{ v: 2n }]);
      } finally {
        seqProto.close();
        seqCh.port1.close();
        seqCh.port2.close();
        await seqOwner.close();
      }
    }
  });
});
