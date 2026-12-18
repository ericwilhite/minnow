/**
 * SQL errors raised inside the owner cross a real `MessageChannel` and arrive on the client as
 * their own classes: `instanceof MinnowError` and `instanceof` the specific class both hold, and
 * `code` and `sqlState` (PostgreSQL's SQLSTATE for the condition) are preserved.
 */
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { MinnowError } from "../../minnow-error.js";
import {
  CheckViolationError,
  NotNullViolationError,
  UniqueViolationError,
} from "../access/modify.js";
import {
  CannotConvertError,
  CardinalityError,
  DivisionByZeroError,
  NumericOutOfRangeError,
  ParameterBindError,
} from "../exec/errors.js";
import { PlanningError } from "../planning-error.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { ClientClosedError, defaultErrorRegistry } from "../owner/errors.js";
import { openOwner, type Owner } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";
import type { Param } from "../owner/api.js";

interface Case {
  readonly name: string;
  readonly sql: string;
  readonly params?: readonly Param[];
  readonly write?: boolean;
  readonly type: abstract new (...args: never[]) => Error;
  readonly code: string;
  /** PostgreSQL's SQLSTATE for the condition (Appendix A, "PostgreSQL Error Codes"). */
  readonly sqlState: string;
}

const CASES: readonly Case[] = [
  {
    name: "division by zero",
    sql: "SELECT 1 / 0 AS q",
    type: DivisionByZeroError,
    code: "MINNOW_DIVISION_BY_ZERO",
    sqlState: "22012",
  },
  {
    name: "integer overflow",
    sql: "SELECT 2147483647::integer + 1 AS q",
    type: NumericOutOfRangeError,
    code: "MINNOW_NUMERIC_OUT_OF_RANGE",
    sqlState: "22003",
  },
  {
    name: "scalar subquery returning two rows",
    sql: "SELECT (SELECT id FROM t) AS q",
    type: CardinalityError,
    code: "MINNOW_CARDINALITY",
    sqlState: "21000",
  },
  {
    name: "NaN to integer",
    sql: "SELECT 'NaN'::numeric::integer AS q",
    type: CannotConvertError,
    code: "MINNOW_CANNOT_CONVERT",
    sqlState: "0A000",
  },
  {
    name: "parameter that does not fit its slot",
    sql: "SELECT id FROM t WHERE id = $1",
    params: [2 ** 40],
    type: ParameterBindError,
    code: "MINNOW_PARAMETER_BIND",
    sqlState: "22003",
  },
  {
    name: "unknown column",
    sql: "SELECT missing FROM t",
    type: PlanningError,
    code: "MINNOW_PLANNING",
    sqlState: "42703",
  },
  {
    name: "duplicate primary key",
    sql: "INSERT INTO t (id, label) VALUES (1, 'again')",
    write: true,
    type: UniqueViolationError,
    code: "MINNOW_UNIQUE_VIOLATION",
    sqlState: "23505",
  },
  {
    name: "NULL into a NOT NULL column",
    sql: "INSERT INTO t (id, label) VALUES (9, NULL)",
    write: true,
    type: NotNullViolationError,
    code: "MINNOW_NOT_NULL_VIOLATION",
    sqlState: "23502",
  },
  {
    name: "CHECK constraint",
    sql: "INSERT INTO t (id, label) VALUES (-1, 'negative')",
    write: true,
    type: CheckViolationError,
    code: "MINNOW_CHECK_VIOLATION",
    sqlState: "23514",
  },
];

describe("SQL errors crossing the owner port", () => {
  let owner: Owner;
  let channel: MessageChannel;
  let client: MinnowDatabaseClient;

  beforeAll(async () => {
    owner = await openOwner({ backend: new MemoryBackend() });
    channel = new MessageChannel();
    const protocol = new ProtocolClient();
    owner.accept(channel.port2);
    await protocol.connect(channel.port1);
    client = new MinnowDatabaseClient(protocol, {
      ready: Promise.resolve(),
      close: async () => {
        channel.port1.close();
        channel.port2.close();
      },
    });
    await client.execute(
      "CREATE TABLE t (id INTEGER PRIMARY KEY, label TEXT NOT NULL, CHECK (id > 0))",
    );
    await client.execute("INSERT INTO t (id, label) VALUES (1, 'one'), (2, 'two')");
  });

  afterAll(async () => {
    await client.close();
    await owner.close();
  });

  for (const testCase of CASES) {
    it(`${testCase.name}: ${testCase.type.name} ${testCase.sqlState}`, async () => {
      const run = testCase.write === true ? client.execute.bind(client) : client.query.bind(client);
      const error = await run(testCase.sql, testCase.params).then(
        () => {
          throw new Error(`${testCase.sql} succeeded`);
        },
        (caught: unknown) => caught,
      );
      expect(error).toBeInstanceOf(testCase.type);
      expect(error).toBeInstanceOf(MinnowError);
      expect(error instanceof MinnowError).toBe(true);
      // Rebuilt from the client's registry on the class's own prototype, not the owner's object.
      expect(Object.getPrototypeOf(error)).toBe(testCase.type.prototype);
      expect(defaultErrorRegistry.get(testCase.type.name)).toBe(testCase.type);
      expect(error).toMatchObject({
        name: testCase.type.name,
        code: testCase.code,
        sqlState: testCase.sqlState,
      });
    });
  }

  it("keeps the client healthy after every refusal", async () => {
    expect((await client.query("SELECT count(*) AS n FROM t")).rows()).toEqual([{ n: 2 }]);
  });

  it("recognises client-side Minnow errors and rejects foreign ones", () => {
    expect(new ClientClosedError()).toBeInstanceOf(MinnowError);
    expect(new TypeError("plain")).not.toBeInstanceOf(MinnowError);
    expect(Object.assign(new Error("lookalike"), { code: "MINNOW_X" })).not.toBeInstanceOf(
      MinnowError,
    );
    expect((null as unknown) instanceof MinnowError).toBe(false);
    // Subclasses keep ordinary prototype-chain instanceof.
    expect(new ClientClosedError()).not.toBeInstanceOf(DivisionByZeroError);
  });
});
