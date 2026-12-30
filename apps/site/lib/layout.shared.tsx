import type { BaseLayoutProps } from "fumadocs-ui/layouts/shared";
import { PixelLogo } from "@/components/logo";

/**
 * Shared chrome for every layout: the wordmark, the top-level links, and the repository.
 *
 * Which version a reader is on is the version picker's job, at the top of the docs sidebar, so
 * that it sits with the pages it applies to rather than over the console and the benchmarks —
 * which are always the current release.
 */
export function baseOptions(): BaseLayoutProps {
  return {
    nav: {
      title: (
        <span className="inline-flex items-center gap-2.5 text-[18px] font-semibold tracking-[-0.04em]">
          <PixelLogo size={28} />
          <span>Minnow</span>
        </span>
      ),
      transparentMode: "top",
    },
    links: [
      { text: "Docs", url: "/docs", active: "nested-url" },
      { text: "Console", url: "/#console" },
      { text: "Benchmarks", url: "/benchmarks" },
      { text: "AI & LLMs", url: "/docs/reference/agents" },
    ],
    githubUrl: "https://github.com/ericwilhite/minnow",
  };
}
