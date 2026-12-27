"use client";

import { useEffect, useState } from "react";
import styles from "@/app/(home)/home.module.css";

const command = "npm install @minnowdb/core@beta";

export function Install() {
  const [message, setMessage] = useState("");
  useEffect(() => {
    if (!message) return;
    const timer = setTimeout(() => setMessage(""), 2400);
    return () => clearTimeout(timer);
  }, [message]);

  async function copy() {
    try {
      await navigator.clipboard.writeText(command);
      setMessage("Copied!");
    } catch {
      setMessage("Select the command to copy it");
    }
  }

  return (
    <button
      type="button"
      className={styles.install}
      aria-label={`Copy install command, ${command}`}
      onClick={() => void copy()}
    >
      <code>{command}</code>
      <svg
        viewBox="0 0 18 18"
        width="17"
        height="17"
        fill="none"
        stroke="currentColor"
        strokeWidth="1.5"
        aria-hidden="true"
      >
        <rect x="6" y="6" width="10" height="10" rx="2" />
        <path d="M11 4V3a1 1 0 0 0-1-1H3a1 1 0 0 0-1 1v7a1 1 0 0 0 1 1h1" />
      </svg>
      <span role="status">{message}</span>
    </button>
  );
}
