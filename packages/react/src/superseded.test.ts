// @vitest-environment happy-dom
import { act, createElement, useState, type ReactElement } from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vitest";
import { connectWorkerClient } from "@minnowdb/core/client";
import { useLiveQuery } from "./index.js";
import { createWorkerFixture } from "./worker-fixture.test.fixture.js";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

it("a component mounted in a superseded tab shows the error, and the rest of the page stays", async () => {
  const { createOwnerWorker, locks } = createWorkerFixture();
  const tab = (version: number) =>
    connectWorkerClient({
      createOwnerWorker,
      locks,
      database: "superseded-page",
      appVersion: version,
      minAppVersion: version,
      whenSuperseded: "prompt",
      openBroker: null,
      platform: { mobile: false },
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
    });
  const old = tab(1);
  await old.ready();

  function Count(): ReactElement {
    const [query] = useState(() => old.liveQuery("SELECT 1 AS n"));
    const snapshot = useLiveQuery(query);
    return createElement(
      "output",
      null,
      snapshot.status === "error" ? (snapshot.error as Error).name : snapshot.status,
    );
  }
  function Page({ counts }: { readonly counts: boolean }): ReactElement {
    return createElement(
      "main",
      null,
      createElement("input", { defaultValue: "not saved yet" }),
      counts ? createElement(Count) : null,
    );
  }

  const container = document.createElement("div");
  const root = createRoot(container);
  act(() => {
    root.render(createElement(Page, { counts: false }));
  });
  const field = container.querySelector("input");
  const newer = tab(2);
  await newer.ready();
  await vi.waitFor(() => {
    expect(old.status).toBe("superseded");
  });
  act(() => {
    root.render(createElement(Page, { counts: true }));
  });
  await act(() =>
    vi.waitFor(() => {
      expect(container.querySelector("output")?.textContent).toBe("SupersededError");
    }),
  );
  expect(container.querySelector("input")).toBe(field);
  act(() => {
    root.unmount();
  });
  await Promise.all([old.close(), newer.close()]);
});
