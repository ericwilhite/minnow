// @vitest-environment happy-dom
import { act, createElement } from "react";
import { createRoot } from "react-dom/client";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { MinnowDatabaseClient } from "@minnowdb/core/client";

const listeners = new Set<() => void>();
let currentValue = "const x = 1;";

const sharedModel = {
  getValue: () => currentValue,
  setValue: (next: string) => {
    currentValue = next;
    for (const listener of [...listeners]) listener();
  },
  onDidChangeContent: (listener: () => void) => {
    listeners.add(listener);
    return {
      dispose: () => {
        listeners.delete(listener);
      },
    };
  },
};

vi.mock("./monaco", () => ({
  compile: vi.fn(),
  loadMonaco: vi.fn(async () => ({
    Uri: { parse: (value: string) => value },
    KeyMod: { CtrlCmd: 1 },
    KeyCode: { Enter: 2 },
    editor: {
      getModel: () => sharedModel,
      createModel: () => sharedModel,
      setTheme: () => undefined,
      create: () => ({
        getModel: () => sharedModel,
        addCommand: () => undefined,
        onDidChangeModelContent: () => ({ dispose: () => undefined }),
        getAction: () => undefined,
        focus: () => undefined,
        dispose: () => undefined,
      }),
    },
  })),
}));

const { TypeScriptConsole } = await import("./typescript-console");

describe("TypeScriptConsole Monaco listener lifecycle", () => {
  afterEach(() => {
    listeners.clear();
    window.localStorage.clear();
  });

  it("disposes the shared model's onDidChangeContent listener on unmount", async () => {
    (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
    const container = document.createElement("div");
    document.body.append(container);
    const client = {} as MinnowDatabaseClient;

    const mountOnce = async (): Promise<void> => {
      const root = createRoot(container);
      await act(async () => {
        root.render(createElement(TypeScriptConsole, { client, height: 300, theme: "light" }));
        await Promise.resolve();
        await Promise.resolve();
      });
      expect(listeners.size).toBe(1);
      await act(async () => {
        root.unmount();
      });
    };

    try {
      await mountOnce();
      expect(listeners.size).toBe(0);

      await mountOnce();
      expect(listeners.size).toBe(0);
    } finally {
      container.remove();
    }
  });
});
