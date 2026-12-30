"use client";
/**
 * The playground's entry point. The console is loaded only in the browser: it constructs a
 * worker, opens IndexedDB, and mounts a CodeMirror editor, none of which exist while the page is
 * being prerendered.
 */
import { useEffect, useRef, useState } from "react";
import dynamic from "next/dynamic";

const Console = dynamic(async () => (await import("./console")).PlaygroundConsole, {
  ssr: false,
  loading: () => (
    <div className="minnow-placeholder flex items-center justify-center" style={{ height: 620 }}>
      <p className="text-sm text-fd-muted-foreground">Loading the console…</p>
    </div>
  ),
});

export function Playground({ height }: { height?: number }) {
  return <Console {...(height === undefined ? {} : { height })} />;
}

/** The comparison uses its own temporary data. Wait until the editors are near before loading the console. */
export function RetailDemo() {
  const container = useRef<HTMLDivElement>(null);
  const [visible, setVisible] = useState(false);

  useEffect(() => {
    const observer = new IntersectionObserver(
      (entries) => {
        if (!entries.some((entry) => entry.isIntersecting)) return;
        observer.disconnect();
        setVisible(true);
      },
      { rootMargin: "200px 0px" },
    );
    if (container.current) observer.observe(container.current);
    return () => observer.disconnect();
  }, []);

  return <div ref={container}>{visible ? <Console showSales /> : null}</div>;
}
