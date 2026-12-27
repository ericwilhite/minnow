"use client";

import dynamic from "next/dynamic";
import Image from "next/image";
import { basePath } from "@/lib/versions";
import { useEffect, useRef, useState, type ReactNode } from "react";
import styles from "@/app/(home)/home.module.css";
import { dive, glide, heading, type Stop } from "./dive";

const Pond = dynamic(async () => (await import("@/components/pond/pond")).HeroPond, { ssr: false });

/** Pass the panels on the right. Each wide turn lines up with the middle of an illustration. */
function measure(root: HTMLElement, start: HTMLElement, tank: HTMLElement) {
  const { width, top } = root.getBoundingClientRect();
  const small = width < 760;
  const origin = start.getBoundingClientRect();
  const first = {
    x: origin.left + origin.width / 2,
    y: origin.top + origin.height / 2 - top,
    width: origin.width,
  };
  const stops: Stop[] = [];
  let left = true;
  for (const section of root.querySelectorAll("[data-panel], [data-bank]")) {
    const box = section.getBoundingClientRect();
    if (section.hasAttribute("data-panel")) {
      const margin = { x: width - box.left / 2, width: Math.min(box.left * 1.4, 116) };
      stops.push(
        {
          y: box.top - top - (small ? 180 : 230),
          x: width * (small ? 0.95 : 0.78),
          width: small ? width * 0.11 : Math.min(width * 0.21, 255),
        },
        { ...margin, y: box.top - top },
        { ...margin, y: box.bottom - top },
      );
      continue;
    }
    left = !left;
    const edge = small ? 0.043 : 0.1;
    const bank = {
      x: width * (left ? edge : 1 - edge),
      width: small ? width * 0.12 : Math.min(width * 0.11, 165),
    };
    if (small) {
      // In the stacked layout, cross by the illustration and stay clear of the text below it.
      stops.push({ ...bank, y: box.top - top + 175 }, { ...bank, y: box.bottom - top - 65 });
    } else {
      stops.push({ ...bank, y: box.top - top + box.height / 2 });
    }
  }

  const pond = tank.getBoundingClientRect();
  const last = { x: width * 0.62, y: pond.top - top + pond.height / 2, width: pond.height * 0.3 };
  stops.push({ x: width * (small ? 0.97 : 0.87), y: pond.top - top - 90, width: small ? 20 : 115 });
  return {
    first,
    last,
    route: [first, ...stops, last] as const,
    end: pond.bottom + window.scrollY - window.innerHeight,
    middle: window.innerHeight * 0.5,
  };
}

export function River({ children }: { children: ReactNode }) {
  const river = useRef<HTMLDivElement>(null);
  const pond = useRef<HTMLElement>(null);
  const [ready, setReady] = useState(false);
  const [paused, setPaused] = useState(false);
  const [fishing, setFishing] = useState(false);

  useEffect(() => {
    const root = river.current;
    const tank = pond.current;
    const start = root?.querySelector<HTMLElement>("[data-start]");
    const swimmer = start?.firstElementChild;
    if (!root || !tank || !start || !(swimmer instanceof HTMLElement)) return;
    const still = matchMedia("(prefers-reduced-motion: reduce)");
    let layout: ReturnType<typeof measure>;
    let frame = 0;
    let inPond = false;
    let depth: number | undefined;
    let lastPaint = 0;
    let direction = 1;

    const paint = (now: number) => {
      frame = 0;
      const { first, last, route, end, middle } = layout;
      const scroll = window.scrollY;
      // Start at the illustrated surface, cruise near mid-screen, then dive into the pond
      // before the page runs out of scroll. Reverse the same path on the way back up.
      const cruise = scroll + first.y + (middle - first.y) * Math.min(1, scroll / first.y);
      const entry = Math.max(0, Math.min(1, (scroll - end + 380) / 320));
      const target = cruise + (last.y - cruise) * entry;
      const previous = depth ?? target;
      // Anchor navigation can skip several screens. Don't replay the entire route on a jump.
      depth =
        Math.abs(target - previous) > window.innerHeight || entry === 1
          ? target
          : glide(previous, target, Math.min(32, now - lastPaint));
      lastPaint = now;
      if (depth !== target) schedule();
      if (depth !== previous) direction = Math.sign(depth - previous);
      const fish = dive(route, depth);
      const ahead = dive(route, depth + 10 * direction);
      const behind = dive(route, depth - 10 * direction);
      const { facing, tilt } = heading(ahead.x - behind.x, ahead.y - behind.y);
      const leaveSurface = Math.min(1, Math.max(0, (depth - first.y) / 130));
      const dx = fish.x - first.x;
      const dy = fish.y - first.y;
      swimmer.style.translate = `${String(dx)}px ${String(dy)}px`;
      swimmer.style.scale = String(fish.width / first.width);
      swimmer.style.setProperty("--tilt", `${String(tilt * leaveSurface)}deg`);
      swimmer.style.setProperty("--facing", depth <= first.y ? "1" : String(facing));
      if (inPond !== (entry === 1)) {
        inPond = !inPond;
        swimmer.hidden = inPond;
        setFishing(inPond);
      }
    };
    const schedule = () => {
      if (!frame) frame = requestAnimationFrame(paint);
    };
    const resize = () => {
      layout = measure(root, start, tank);
      schedule();
    };
    const observer = new ResizeObserver(resize);
    const stop = () => {
      observer.disconnect();
      window.removeEventListener("scroll", schedule);
      cancelAnimationFrame(frame);
      frame = 0;
    };
    const motion = () => {
      stop();
      if (still.matches || paused) {
        swimmer.removeAttribute("style");
        swimmer.hidden = false;
        setFishing(true);
        return;
      }
      inPond = false;
      depth = undefined;
      swimmer.hidden = false;
      setFishing(false);
      resize();
      observer.observe(root);
      observer.observe(start);
      for (const panel of root.querySelectorAll("[data-panel]")) observer.observe(panel);
      window.addEventListener("scroll", schedule, { passive: true });
    };

    motion();
    setReady(true);
    still.addEventListener("change", motion);
    return () => {
      still.removeEventListener("change", motion);
      stop();
    };
  }, [paused]);

  return (
    <div className={styles.river} ref={river} data-paused={paused}>
      <div className={styles.depths}>
        <Image src={`${basePath}/depths.webp`} alt="" fill />
      </div>
      {children}
      <button
        className={styles.pause}
        disabled={!ready}
        type="button"
        aria-label={paused ? "Play animation" : "Pause animation"}
        onClick={() => setPaused(!paused)}
      >
        <svg width="16" height="16" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true">
          <path d={paused ? "M3 1 14 8 3 15Z" : "M3 2h3v12H3Zm7 0h3v12h-3Z"} />
        </svg>
      </button>
      <section className={styles.pond} aria-label="Minnow tank" ref={pond}>
        {fishing ? <Pond river paused={paused} /> : null}
      </section>
    </div>
  );
}

export function Swimmer() {
  const pupil = useRef<SVGGElement>(null);
  const [heart, setHeart] = useState(false);

  useEffect(() => {
    if (!heart) return;
    const timer = window.setTimeout(() => setHeart(false), 1350);
    return () => window.clearTimeout(timer);
  }, [heart]);

  return (
    <div data-start="" className={styles.start}>
      <div className={styles.swimmer}>
        <div className={styles.turn}>
          <button
            type="button"
            aria-label="Play with the minnow"
            className={styles.fish}
            onClick={() => setHeart(true)}
            onPointerMove={({ currentTarget, nativeEvent }) => {
              // Pointer offsets stay in the sprite's local axes as the fish turns.
              const x = (nativeEvent.offsetX * 88) / currentTarget.clientWidth - 13;
              const y = (nativeEvent.offsetY * 44) / currentTarget.clientHeight - 19.5;
              const distance = Math.max(5, Math.hypot(x, y));
              pupil.current?.setAttribute(
                "transform",
                `translate(${((x * 1.6) / distance).toFixed(2)} ${((y * 1.25) / distance).toFixed(2)})`,
              );
            }}
            onPointerLeave={() => pupil.current?.removeAttribute("transform")}
          >
            <span className={styles.sprite}>
              <i />
              <i />
              <i />
              <i />
              <svg
                className={styles.eye}
                aria-hidden="true"
                viewBox="0 0 88 44"
                shapeRendering="crispEdges"
              >
                <path fill="#effff3" d="M9 16h2v-1h4v1h2v2h1v4h-2v2h-6v-1H9v-1H8v-4h1Z" />
                <g ref={pupil} data-pupil="">
                  <g className={heart ? styles.blink : undefined}>
                    <path fill="#061e3c" d="M10 17h1v-1h4v1h1v1h1v4h-1v1h-5v-1h-1v-1H9v-3h1Z" />
                    <path fill="#fff" d="M10 17h3v3h-3Z" />
                    <path fill="#52bdbd" d="M14 21h2v1h-2Z" />
                  </g>
                </g>
              </svg>
              {heart && (
                <svg
                  data-heart=""
                  className={styles.heart}
                  aria-hidden="true"
                  viewBox="0 0 11 10"
                  shapeRendering="crispEdges"
                >
                  <path
                    fill="#ff7965"
                    d="M1 0h3v1h1v1h1V1h1V0h3v1h1v4h-1v1H9v1H8v1H7v1H6v1H5V9H4V8H3V7H2V6H1V5H0V1h1Z"
                  />
                  <path fill="#ffe89d" d="M1 1h2v1H2v2H1Z" />
                  <path fill="#e5485b" d="M9 4h1v1H9v1H8v1H7v1H6V7h1V6h1V5h1Z" />
                </svg>
              )}
            </span>
          </button>
        </div>
      </div>
    </div>
  );
}
