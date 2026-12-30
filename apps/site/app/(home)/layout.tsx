import "@fontsource-variable/geist";
import type { ReactNode } from "react";
import { HomeLayout } from "fumadocs-ui/layouts/home";
import { baseOptions } from "@/lib/layout.shared";
import styles from "./home.module.css";

export default function Layout({ children }: { children: ReactNode }) {
  const options = baseOptions();
  return (
    <HomeLayout
      {...options}
      className={styles.home}
      nav={{
        ...options.nav,
        title: (
          <span className={styles.wordmark}>
            <svg viewBox="0 0 24 14" width="38" aria-hidden="true" fill="currentColor">
              <path d="M0 2h2v1h2v2h2v-2h3V1h4V0h4v2h2v1h2v2h2v1h1v2h-2v2h-3v2h-4v2h-3v-1H9v-2H6V9H4v2H2v1H0V9h1V5H0Z" />
              <path d="M17 4h2v2h-2z" fill="#04243a" />
            </svg>
            Minnow
          </span>
        ),
      }}
    >
      {children}
    </HomeLayout>
  );
}
