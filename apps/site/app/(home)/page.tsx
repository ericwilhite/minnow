import Link from "next/link";
import { Comparison } from "@/components/home/comparison";
import { River, Swimmer } from "@/components/home/river";
import {
  Columns,
  SharedTabs,
  LiveQuery,
  Search,
  Compatibility,
} from "@/components/home/illustrations";
import { Install } from "@/components/home/install";
import { RetailDemo } from "@/components/playground/playground";
import { buildVersion } from "@/lib/versions";
import styles from "./home.module.css";

function Arrow() {
  return (
    <svg
      width="19"
      height="19"
      viewBox="0 0 20 20"
      aria-hidden="true"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.8"
      strokeLinecap="round"
      strokeLinejoin="round"
    >
      <path d="M3 10h14m-6-6 6 6-6 6" />
    </svg>
  );
}

export default function HomePage() {
  return (
    <River>
      <section className={styles.hero} aria-labelledby="headline">
        <div className={styles.wrap}>
          <div className={styles.copy}>
            <Link className={styles.release} href="/docs/changelog">
              <span aria-hidden="true" />
              Minnow {buildVersion.version}
              <svg
                width="12"
                height="12"
                viewBox="0 0 12 12"
                fill="none"
                stroke="currentColor"
                strokeWidth="1.5"
                aria-hidden="true"
              >
                <path d="M2 10 10 2M3 2h7v7" />
              </svg>
            </Link>
            <h1 id="headline">
              A columnar SQL
              <br /> database for
              <br /> the <em>browser.</em>
            </h1>
            <p>
              Run PostgreSQL-style queries on local data. Minnow runs in plain JavaScript, with no
              server or WebAssembly required.
            </p>
            <div className={styles.actions}>
              <a href="#benchmark" className={styles.primary}>
                See benchmarks <Arrow />
              </a>
              <Link href="/docs" className={styles.docs}>
                Read the docs
              </Link>
              <Install />
            </div>
          </div>
          <div data-shoal="" className={styles.shoal}>
            <svg viewBox="0 0 500 420" fill="currentColor" aria-hidden="true">
              <defs>
                <path
                  id="fry"
                  d="M0 5h2V3h3V2h8v1h4v2h2V4h2V2h2v3h-1v2h1v3h-2V8h-2V7h-3v2h-4v1H6V9H3V8H1V7H0Z"
                />
              </defs>
              <g opacity=".5">
                <use href="#fry" x="240" y="34" />
                <use href="#fry" transform="translate(292 50) scale(1.4)" />
                <use href="#fry" transform="translate(316 12) scale(.72)" />
                <use href="#fry" x="350" y="38" />
                <use href="#fry" transform="translate(390 66) scale(.62)" />
              </g>
              <g opacity=".32">
                <use href="#fry" transform="translate(48 348) scale(-1.2 1.2)" />
                <use href="#fry" transform="translate(95 370) scale(-.76 .76)" />
                <use href="#fry" transform="translate(12 386) scale(-.86 .86)" />
                <use href="#fry" transform="translate(-14 364) scale(-.6 .6)" />
              </g>
            </svg>
            <Swimmer />
          </div>
        </div>
        <nav className={styles.explore} aria-label="Explore Minnow">
          <Link href="/docs/adapters">Kysely adapter</Link>
          <Link href="/docs/comparison">Compare databases</Link>
          <Link href="/docs/reference/versioning">Versioning &amp; storage changes</Link>
        </nav>
        <a className={styles.down} href="#benchmark">
          Scroll to dive
          <svg width="20" height="17" viewBox="0 0 12 10" fill="currentColor" aria-hidden="true">
            <path id="chevron" d="M0 0h3v2h2v1h2V2h2V0h3v2h-2v2H8v1H4V4H2V2H0Z" />
            <use href="#chevron" y="5" opacity=".55" />
          </svg>
        </a>
      </section>

      <section className={styles.demo} aria-labelledby="benchmark-title" id="benchmark">
        <div className={styles.wrap}>
          <span className={styles.kicker}>Benchmarks</span>
          <h2 id="benchmark-title">Minnow vs. other browser databases</h2>
          <Comparison />
        </div>
      </section>

      <section className={styles.details} aria-label="Inside Minnow">
        <div className={styles.wrap}>
          <article className={styles.story} data-bank="">
            <Columns />
            <div>
              <span className={styles.kicker}>Columnar storage</span>
              <h2>Just the columns you ask for.</h2>
              <p>
                When a query filters or aggregates a few columns, Minnow decodes only those
                compressed columns and skips the rest of every row — keeping analytical scans fast
                even on wide tables.
              </p>
              <Link href="/benchmarks">
                Compare database engines <Arrow />
              </Link>
            </div>
          </article>
          <article className={styles.story} data-bank="">
            <SharedTabs />
            <div>
              <span className={styles.kicker}>Shared storage</span>
              <h2>One database across tabs.</h2>
              <p>
                Write data in one tab while another queries the latest committed snapshot lock-free.
                A single elected worker owns OPFS or IndexedDB storage and fails over automatically
                when tabs close.
              </p>
              <Link href="/docs/engine/workers">
                See how tabs share a worker <Arrow />
              </Link>
            </div>
          </article>
          <article className={styles.story} data-bank="">
            <LiveQuery />
            <div>
              <span className={styles.kicker}>Live queries</span>
              <h2>A query you can subscribe to.</h2>
              <p>
                Subscribe any SQL query directly to your UI. Whenever a tab commits a change that
                affects the result, Minnow re-runs it and pushes the updated snapshot automatically.
              </p>
              <Link href="/docs/extensions/live-queries">
                Subscribe to a query <Arrow />
              </Link>
            </div>
          </article>
          <article className={styles.story} data-bank="">
            <Search />
            <div>
              <span className={styles.kicker}>Full-text search</span>
              <h2>Rank results right in SQL.</h2>
              <p>
                Search across any text columns with MATCH, rank results by relevance with BM25, and
                combine prefix autocomplete with ordinary SQL filters in one query.
              </p>
              <Link href="/docs/sql/full-text-search">
                Explore full-text search <Arrow />
              </Link>
            </div>
          </article>
          <article className={styles.story} data-bank="">
            <Compatibility />
            <div>
              <span className={styles.kicker}>SQL support</span>
              <h2>Know which PostgreSQL features work.</h2>
              <p>
                Minnow supports a subset of PostgreSQL syntax, including window functions, recursive
                queries and upserts. Check the examples to see where behavior differs.
              </p>
              <Link href="/docs/sql/feature-matrix">
                See PostgreSQL compatibility <Arrow />
              </Link>
              <Link href="/docs/conformance">
                See how it is tested <Arrow />
              </Link>
            </div>
          </article>
        </div>
      </section>

      <section className={styles.demo} aria-labelledby="console-title" id="console">
        <div className={styles.wrap}>
          <header className={styles.intro}>
            <span className={styles.kicker}>Live console</span>
            <h2 id="console-title">Now try your own query.</h2>
            <p>
              Explore three years of sales from a sample coffee retailer. Write SQL or switch to
              TypeScript. Both editors share one local database.
            </p>
          </header>
          <div className={styles.editor} data-panel="">
            <RetailDemo />
          </div>
        </div>
      </section>
    </River>
  );
}
