/**
 * Law (the contract comment of `countOperations`): every storage operation counts from its start
 * until it settles, however it settles and whoever started it. A wait beside one is not refused
 * (`MemoryGovernor.watchQuiet`), so an operation left out refuses healthy statements, and one that
 * never leaves the count lets a statement wait forever.
 */
import { expect, it } from "vitest";
import type { StoreSession } from "./contract.js";
import { MemoryBackend } from "./memory-store.js";
import { countOperations, operationsOf } from "./operations.js";

const open = async () => {
  const backend = new MemoryBackend();
  return await backend.open(await backend.acquire());
};
/** Every method of a session but those that are no operation. */
const operations = (session: StoreSession): Array<keyof StoreSession> => {
  const names = new Set<string>();
  for (
    let at: object | null = session;
    at !== null && at !== Object.prototype;
    at = Object.getPrototypeOf(at) as object | null
  )
    for (const name of Object.getOwnPropertyNames(at)) names.add(name);
  return [...names].filter(
    (name) =>
      !["constructor", "metadata", "logLength", "estimateRoom", "close"].includes(name) &&
      !name.startsWith("#") &&
      typeof (session as unknown as Record<string, unknown>)[name] === "function" &&
      name in countOperations(session),
  ) as Array<keyof StoreSession>;
};

it("counts each operation until it settles", async () => {
  const session = await open(),
    names = operations(session);
  expect(names).toEqual(expect.arrayContaining(["publish", "writeData", "readData", "flushLog"]));
  const metadata = session.metadata?.();
  if (metadata === undefined || metadata === null) throw new Error("no metadata store");
  const each: Array<[string, object, () => object | null | undefined]> = [
    ...names.map((name): [string, object, () => object] => [
      name,
      session,
      () => countOperations(session),
    ]),
    ...["read", "write", "reset"].map((name): [string, object, () => object | null | undefined] => [
      name,
      metadata,
      () => countOperations(session).metadata?.(),
    ]),
  ];
  for (const [name, target, wrapped] of each)
    for (const settles of ["resolves", "rejects"] as const) {
      let settle: () => void = () => undefined;
      const pending = new Promise<string>((resolve, reject) => {
        settle = () => {
          if (settles === "resolves") resolve("done");
          else reject(new Error("done"));
        };
      });
      // Replaced after the session was wrapped, as a test does.
      const counted = wrapped() as Record<string, () => Promise<string>>,
        count = operationsOf(countOperations(session));
      Object.assign(target, { [name]: () => pending });
      const before = count.moved;
      const call = counted[name]?.();
      expect(count, name).toMatchObject({ inFlight: 1, moved: before + 1 });
      settle();
      expect(await call?.catch((error: unknown) => (error as Error).message), name).toBe("done");
      await Promise.resolve();
      expect(count, name).toMatchObject({ inFlight: 0, moved: before + 2 });
    }
});

it("keeps one count for a session, however often it is wrapped", async () => {
  const session = await open(),
    counted = countOperations(session);
  expect(countOperations(session)).toBe(counted);
  expect(countOperations(counted)).toBe(counted);
  expect(operationsOf(countOperations(await open()))).not.toBe(operationsOf(counted));
  expect(() => operationsOf(session)).toThrow(TypeError);
});

it("passes everything on: values as they are now, arguments, results and errors", async () => {
  const session = await open(),
    counted = countOperations(session);
  for (const name of ["epoch", "rootWriterToken", "keepsWrites", "reclaimsInterior"] as const)
    expect(counted[name]).toBe(session[name]);
  expect(counted.logLength()).toBe(session.logLength());
  const range = [{ offset: 0, length: 3 }];
  await counted.writeData(0, new Uint8Array([1, 2, 3]));
  expect((await session.readData(range)).map((bytes) => [...bytes])).toEqual([[1, 2, 3]]);
  await counted.close();
  await expect(counted.readData(range)).rejects.toThrow();
});

it("counts a pause of the write path as an operation", async () => {
  const count = operationsOf(countOperations(await open()));
  let end: () => void = () => undefined;
  const pause = new Promise<void>((resolve) => (end = resolve));
  expect(count.during(pause)).toBe(pause);
  expect(count).toMatchObject({ inFlight: 1, moved: 1 });
  end();
  await pause;
  await Promise.resolve();
  expect(count).toMatchObject({ inFlight: 0, moved: 2 });
});
