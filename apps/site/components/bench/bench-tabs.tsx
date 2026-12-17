import Link from "next/link";

export function BenchTabs({ active }: { active: "engines" | "concurrency" }) {
  return (
    <nav
      aria-label="Benchmark suites"
      className="flex flex-wrap gap-2 border-b border-fd-border pb-3"
    >
      <Link
        href="/benchmarks/"
        aria-current={active === "engines" ? "page" : undefined}
        className={
          active === "engines"
            ? "rounded-lg bg-fd-primary px-3.5 py-1.5 text-sm font-medium text-fd-primary-foreground"
            : "rounded-lg border border-fd-border px-3.5 py-1.5 text-sm font-medium text-fd-muted-foreground hover:bg-fd-accent hover:text-fd-foreground"
        }
      >
        Engine Comparison
      </Link>
      <Link
        href="/benchmarks/concurrency/"
        aria-current={active === "concurrency" ? "page" : undefined}
        className={
          active === "concurrency"
            ? "rounded-lg bg-fd-primary px-3.5 py-1.5 text-sm font-medium text-fd-primary-foreground"
            : "rounded-lg border border-fd-border px-3.5 py-1.5 text-sm font-medium text-fd-muted-foreground hover:bg-fd-accent hover:text-fd-foreground"
        }
      >
        Concurrency &amp; Resiliency
      </Link>
    </nav>
  );
}
