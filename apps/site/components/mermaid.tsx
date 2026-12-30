"use client";

import { useEffect, useId, useState } from "react";
import { useSiteTheme } from "@/components/playground/use-site-theme";

/**
 * Serialized queue for mermaid renders because `mermaid.initialize` mutates module-level config.
 * Running one render at a time ensures diagrams on the same page always receive consistent theme
 * variables even when several mount simultaneously or the user flips light/dark mode.
 */
let renderQueue: Promise<void> = Promise.resolve();

function themeVariables(theme: "light" | "dark"): Record<string, string> {
  if (theme === "dark") {
    return {
      darkMode: "true",
      background: "#06182e",
      primaryColor: "#0c2b4a",
      primaryTextColor: "#edf7ff",
      primaryBorderColor: "#42b8d4",
      secondaryColor: "#09233d",
      secondaryTextColor: "#d3e6f7",
      secondaryBorderColor: "#2c6d91",
      tertiaryColor: "#0a3345",
      tertiaryTextColor: "#63fbd1",
      tertiaryBorderColor: "#63fbd1",
      lineColor: "#5cc9db",
      textColor: "#e6f4ff",
      mainBkg: "#0c2b4a",
      nodeBorder: "#42b8d4",
      clusterBkg: "#041225",
      clusterBorder: "#25557a",
      edgeLabelBackground: "#06182e",
      actorBkg: "#0c2b4a",
      actorBorder: "#63fbd1",
      actorTextColor: "#edf7ff",
      actorLineColor: "#35789c",
      signalColor: "#7dd3fc",
      signalTextColor: "#edf7ff",
      labelBoxBkgColor: "#09233d",
      labelBoxBorderColor: "#2c6d91",
      labelTextColor: "#edf7ff",
      loopTextColor: "#63fbd1",
      noteBkgColor: "#0a3345",
      noteBorderColor: "#63fbd1",
      noteTextColor: "#eafcf6",
      activationBkgColor: "#123c61",
      activationBorderColor: "#63fbd1",
      attributeBackgroundColorOdd: "#09223c",
      attributeBackgroundColorEven: "#06182e",
      fontFamily: '"Geist Variable", ui-sans-serif, system-ui, sans-serif',
      fontSize: "14px",
    };
  }

  return {
    darkMode: "false",
    background: "#f4f9fc",
    primaryColor: "#ffffff",
    primaryTextColor: "#0b2239",
    primaryBorderColor: "#0b8770",
    secondaryColor: "#ebf4f9",
    secondaryTextColor: "#0b2239",
    secondaryBorderColor: "#4f8ea8",
    tertiaryColor: "#e3f8f2",
    tertiaryTextColor: "#065f4e",
    tertiaryBorderColor: "#0b8770",
    lineColor: "#2d6d87",
    textColor: "#0b2239",
    mainBkg: "#ffffff",
    nodeBorder: "#0b8770",
    clusterBkg: "#edf5fa",
    clusterBorder: "#96bfd4",
    edgeLabelBackground: "#f4f9fc",
    actorBkg: "#ffffff",
    actorBorder: "#0b8770",
    actorTextColor: "#0b2239",
    actorLineColor: "#7ba7be",
    signalColor: "#1f5a75",
    signalTextColor: "#0b2239",
    labelBoxBkgColor: "#ffffff",
    labelBoxBorderColor: "#7ba7be",
    labelTextColor: "#0b2239",
    loopTextColor: "#0b8770",
    noteBkgColor: "#e6f8f2",
    noteBorderColor: "#0b8770",
    noteTextColor: "#073b32",
    activationBkgColor: "#daf0f7",
    activationBorderColor: "#0b8770",
    attributeBackgroundColorOdd: "#ffffff",
    attributeBackgroundColorEven: "#f0f7fb",
    fontFamily: '"Geist Variable", ui-sans-serif, system-ui, sans-serif',
    fontSize: "14px",
  };
}

export function Mermaid({ chart }: { chart: string }) {
  const theme = useSiteTheme();
  const rawId = useId();
  const [svg, setSvg] = useState<string | null>(null);
  const [failed, setFailed] = useState(false);

  useEffect(() => {
    const controller = new AbortController();
    const isAborted = (): boolean => controller.signal.aborted;
    const safeId = `minnow-mermaid-${rawId.replace(/[^a-zA-Z0-9_-]/g, "")}-${theme}`;

    const task = async (): Promise<void> => {
      if (isAborted()) return;
      try {
        const { default: mermaid } = await import("mermaid");
        if (isAborted()) return;
        mermaid.initialize({
          startOnLoad: false,
          securityLevel: "strict",
          theme: "base",
          themeVariables: themeVariables(theme),
          flowchart: { curve: "basis", padding: 14 },
          sequence: { mirrorActors: false, actorMargin: 44, messageMargin: 36 },
          er: { useMaxWidth: true },
        });
        const rendered = await mermaid.render(safeId, chart);
        if (!isAborted()) {
          setSvg(rendered.svg);
          setFailed(false);
        }
      } catch {
        if (!isAborted()) setFailed(true);
      }
    };

    renderQueue = renderQueue.then(task, task);
    return () => {
      controller.abort();
    };
  }, [chart, rawId, theme]);

  if (failed || svg === null) {
    return (
      <figure className="minnow-mermaid not-prose">
        <pre className="minnow-mermaid-fallback">
          <code>{chart}</code>
        </pre>
      </figure>
    );
  }

  return (
    <figure className="minnow-mermaid not-prose" data-mermaid-rendered="true">
      <div
        className="minnow-mermaid-svg"
        // Mermaid runs with `securityLevel: "strict"` over authored static MDX diagrams.
        dangerouslySetInnerHTML={{ __html: svg }}
      />
    </figure>
  );
}
