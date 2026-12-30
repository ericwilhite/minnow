import {
  Columns,
  Compatibility,
  LiveQuery,
  Search,
  SharedTabs,
} from "@/components/home/illustrations";

export type DocIllustrationKind =
  "columns" | "shared-tabs" | "live-query" | "search" | "compatibility";

const ART = {
  columns: Columns,
  "shared-tabs": SharedTabs,
  "live-query": LiveQuery,
  search: Search,
  compatibility: Compatibility,
} as const;

export function DocIllustration({
  kind,
  eyebrow,
  title,
  caption,
}: {
  kind: DocIllustrationKind;
  eyebrow?: string;
  title: string;
  caption: string;
}) {
  const Art = ART[kind];
  return (
    <figure className="minnow-figure not-prose">
      <div className="minnow-figure-art">
        <Art />
      </div>
      <figcaption className="minnow-figure-copy">
        {eyebrow ? <span className="minnow-figure-eyebrow">{eyebrow}</span> : null}
        <strong className="minnow-figure-title">{title}</strong>
        <p className="minnow-figure-caption">{caption}</p>
      </figcaption>
    </figure>
  );
}
