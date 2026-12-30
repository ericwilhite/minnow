import styles from "./comparison.module.css";

export function ChartBar({ value, percent }: { value: string; percent: number }) {
  return (
    <div className={styles.bar}>
      <div className={styles.track} aria-hidden="true">
        <div style={{ width: `${String(percent)}%` }} />
      </div>
      <strong>{value}</strong>
    </div>
  );
}
