/**
 * The panel's entire stylesheet, adopted into its shadow root. Nothing here reaches the host page
 * and nothing on the host page reaches in; the panel therefore looks the same in every app it is
 * dropped into. Tokens follow the Minnow docs palette and track the viewer's colour scheme, with
 * `theme="light" | "dark"` on the element overriding it.
 */
export const styles = `
:host {
  color-scheme: light;
  --mdt-bg: #ffffff;
  --mdt-bg-secondary: #f7f7f5;
  --mdt-bg-hover: rgba(55, 53, 47, 0.06);
  --mdt-bg-active: rgba(55, 53, 47, 0.1);
  --mdt-bg-code: #f7f6f3;
  --mdt-text: rgb(55, 53, 47);
  --mdt-text-secondary: rgba(55, 53, 47, 0.78);
  --mdt-text-faint: rgba(55, 53, 47, 0.70);
  --mdt-border: rgba(55, 53, 47, 0.12);
  --mdt-border-strong: rgba(55, 53, 47, 0.2);
  --mdt-accent: #1667c0;
  --mdt-accent-bg: rgba(35, 131, 226, 0.09);
  --mdt-selection: rgba(35, 131, 226, 0.28);
  --mdt-danger: #c4433f;
  --mdt-danger-bg: rgba(235, 87, 87, 0.1);
  --mdt-warn: #8a5511;
  --mdt-warn-bg: rgba(203, 145, 47, 0.14);
  --mdt-ok: #1c7c54;
  --mdt-ok-bg: rgba(28, 124, 84, 0.1);
  --mdt-shadow: rgba(15, 15, 15, 0.05) 0 0 0 1px, rgba(15, 15, 15, 0.1) 0 3px 6px,
    rgba(15, 15, 15, 0.2) 0 9px 24px;
  --mdt-sans: ui-sans-serif, -apple-system, BlinkMacSystemFont, "Segoe UI", Helvetica, Arial,
    sans-serif;
  --mdt-header-h: 33px;
  --mdt-control-h: 24px;
  --mdt-mono: ui-monospace, "SF Mono", SFMono-Regular, Menlo, Consolas, monospace;

  font-family: var(--mdt-sans);
  font-size: 14px;
  line-height: 1.5;
  color: var(--mdt-text);
}

@media (prefers-color-scheme: dark) {
  :host(:not([theme="light"])) {
    color-scheme: dark;
    --mdt-bg: #1e1e1e;
    --mdt-bg-secondary: #202020;
    --mdt-bg-hover: rgba(255, 255, 255, 0.055);
    --mdt-bg-active: rgba(255, 255, 255, 0.09);
    --mdt-bg-code: #262626;
    --mdt-text: rgba(255, 255, 255, 0.81);
    --mdt-text-secondary: rgba(255, 255, 255, 0.62);
    --mdt-text-faint: rgba(255, 255, 255, 0.5);
    --mdt-border: rgba(255, 255, 255, 0.11);
    --mdt-border-strong: rgba(255, 255, 255, 0.2);
    --mdt-accent: #529cca;
    --mdt-accent-bg: rgba(82, 156, 202, 0.14);
    --mdt-selection: rgba(82, 156, 202, 0.42);
    --mdt-danger: #ff7369;
    --mdt-danger-bg: rgba(255, 115, 105, 0.14);
    --mdt-warn: #d9a33f;
    --mdt-warn-bg: rgba(217, 163, 63, 0.15);
    --mdt-ok: #4dab7f;
    --mdt-ok-bg: rgba(77, 171, 127, 0.14);
    --mdt-shadow: rgba(15, 15, 15, 0.3) 0 0 0 1px, rgba(15, 15, 15, 0.5) 0 3px 6px,
      rgba(15, 15, 15, 0.7) 0 9px 24px;
  }
}

/* Native controls — scrollbars, select menus — follow the panel's palette, not the host page's. */
:host([theme="dark"]) {
  color-scheme: dark;
  --mdt-bg: #1e1e1e;
  --mdt-bg-secondary: #202020;
  --mdt-bg-hover: rgba(255, 255, 255, 0.055);
  --mdt-bg-active: rgba(255, 255, 255, 0.09);
  --mdt-bg-code: #262626;
  --mdt-text: rgba(255, 255, 255, 0.81);
  --mdt-text-secondary: rgba(255, 255, 255, 0.62);
  --mdt-text-faint: rgba(255, 255, 255, 0.5);
  --mdt-border: rgba(255, 255, 255, 0.11);
  --mdt-border-strong: rgba(255, 255, 255, 0.2);
  --mdt-accent: #529cca;
  --mdt-accent-bg: rgba(82, 156, 202, 0.14);
  --mdt-selection: rgba(82, 156, 202, 0.42);
  --mdt-danger: #ff7369;
  --mdt-danger-bg: rgba(255, 115, 105, 0.14);
  --mdt-warn: #d9a33f;
  --mdt-warn-bg: rgba(217, 163, 63, 0.15);
  --mdt-ok: #4dab7f;
  --mdt-ok-bg: rgba(77, 171, 127, 0.14);
  --mdt-shadow: rgba(15, 15, 15, 0.3) 0 0 0 1px, rgba(15, 15, 15, 0.5) 0 3px 6px,
    rgba(15, 15, 15, 0.7) 0 9px 24px;
}

*, *::before, *::after { box-sizing: border-box; }

/* Every layout rule below sets display, which would otherwise beat the hidden attribute. */
[hidden] { display: none !important; }

/*
 * Selected text keeps the panel's own foreground. Left to the host page or the browser default,
 * a dark panel gets a light selection behind light text and the words disappear.
 */
::selection { background: var(--mdt-selection); color: var(--mdt-text); }

button { font: inherit; color: inherit; }

:focus-visible { outline: 2px solid var(--mdt-accent); outline-offset: 1px; }

.launcher {
  position: fixed;
  width: 40px;
  height: 40px;
  border-radius: 10px;
  border: 1px solid var(--mdt-border-strong);
  background: var(--mdt-bg);
  color: var(--mdt-accent);
  box-shadow: var(--mdt-shadow);
  display: flex;
  align-items: center;
  justify-content: center;
  cursor: pointer;
}
.launcher:hover { background: var(--mdt-bg-hover); }
.launcher svg { width: 21px; height: 21px; }

.panel {
  display: flex;
  flex-direction: column;
  background: var(--mdt-bg);
  border: 1px solid var(--mdt-border-strong);
  border-radius: 10px;
  box-shadow: var(--mdt-shadow);
  overflow: hidden;
}
.panel.floating { position: fixed; }
/* Filling the screen, the window drops its rounded corners the way a maximized one does. */
.panel.maximized { border-radius: 0; }
.panel.maximized .grip, .panel.maximized .resize-edge { display: none; }
.panel.maximized .titlebar { cursor: default; }
/*
 * Inline panels are laid out by the page, so the host has to be a block that can take a height.
 * These are :host rules, which the embedding page's own stylesheet outranks whatever its
 * specificity — a container styled from outside keeps the size and display it was given.
 */
:host([data-minnow-devtools="inline"]) { display: block; height: 100%; }

/*
 * The panel fills a container that has a height of its own, and falls back to a readable default
 * in one that does not, so dropping it into a docs page needs no CSS at all. Both are variables:
 * the host page can set --mdt-height (and --mdt-min-height) on the container instead of passing
 * the height option, which is what a responsive embed wants.
 */
.panel.inline {
  position: relative;
  width: 100%;
  height: var(--mdt-height, 100%);
  min-height: var(--mdt-min-height, 520px);
  /* In flow the panel is framed by the page around it; the drop shadow is for a floating one. */
  box-shadow: none;
}

.titlebar {
  flex: none;
  display: flex;
  align-items: center;
  gap: 8px;
  height: 38px;
  padding: 0 8px 0 12px;
  background: var(--mdt-bg-secondary);
  border-bottom: 1px solid var(--mdt-border);
  /* Sized against itself, so the snapshot chip can step aside on a narrow panel the way the
     sidebars do — the panel's own container is the body below, which the title bar is not in. */
  container: mdt-titlebar / inline-size;
}
.panel.floating .titlebar { cursor: grab; user-select: none; }
.panel.floating .titlebar.dragging { cursor: grabbing; }
.mark { display: flex; color: var(--mdt-accent); }
.mark svg { width: 17px; height: 17px; }
.title { font-size: 12.5px; font-weight: 500; white-space: nowrap; }
.spacer { flex: 1; }

.badge {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  font-family: var(--mdt-mono);
  font-size: 10.5px;
  padding: 2.5px 7px;
  border-radius: 5px;
  white-space: nowrap;
  background: var(--mdt-bg-hover);
  color: var(--mdt-text-secondary);
}
.badge.ok { background: var(--mdt-ok-bg); color: var(--mdt-ok); }
.badge.warn { background: var(--mdt-warn-bg); color: var(--mdt-warn); }
.badge .dot { width: 5px; height: 5px; border-radius: 50%; background: currentColor; }

/* Progress and outcome for the snapshot actions. It is capped on purpose — the title bar belongs
   to the tabs and the badges — so the full text, an error message especially, is in the tooltip.
   It never shrinks past a few words: a chip squeezed to one letter says less than no chip. */
.snap-status {
  display: block;
  flex: 0 1 auto;
  min-width: 84px;
  max-width: 190px;
  overflow: hidden;
  text-overflow: ellipsis;
  line-height: 1.5;
}
.snap-status[hidden] { display: none; }
.snap-status.ok { background: var(--mdt-ok-bg); color: var(--mdt-ok); }
.snap-status.warn { background: var(--mdt-danger-bg); color: var(--mdt-danger); }
/* The picker is driven by the restore button; it is in the title bar only so it stays alive. */
.snap-file { display: none; }
/* Below this there is no room for it beside the tabs, and the buttons are what matter. */
@container mdt-titlebar (max-width: 520px) {
  .snap-status { display: none; }
  .titlebar > .badge:not(.snap-status) { display: none; }
  .title { display: none; }
}

.winbtn {
  flex: none;
  width: 24px;
  height: 24px;
  border: none;
  border-radius: 5px;
  background: transparent;
  color: var(--mdt-text-faint);
  cursor: pointer;
  display: flex;
  align-items: center;
  justify-content: center;
}
.winbtn:hover { background: var(--mdt-bg-hover); color: var(--mdt-text); }
.winbtn svg { width: 14px; height: 14px; }

/* Size containers, so the sidebars react to the panel's width rather than the browser's. */
.panel-body { flex: 1; display: flex; min-height: 0; container: mdt-panel / inline-size; }
.views { flex: 1; display: flex; flex-direction: column; min-width: 0; min-height: 0; }
.views > * { flex: 1; min-height: 0; }

.tabs { display: flex; gap: 2px; margin-left: 4px; }
.tab {
  font-size: 12px;
  padding: 3px 9px;
  border: none;
  border-radius: 5px;
  background: transparent;
  color: var(--mdt-text-secondary);
  cursor: pointer;
}
.tab:hover { background: var(--mdt-bg-hover); }
.tab.on { background: var(--mdt-bg-active); color: var(--mdt-text); }

/* --- sidebars ------------------------------------------------------------------------------- */

.side { flex: none; display: flex; flex-direction: column; min-height: 0; }
.side-head {
  flex: none;
  display: flex;
  align-items: center;
  gap: 6px;
  height: var(--mdt-header-h);
  padding: 0 4px 0 10px;
  border-bottom: 1px solid var(--mdt-border);
}
.side-title {
  font-size: 10.5px;
  text-transform: uppercase;
  letter-spacing: 0.07em;
  color: var(--mdt-text-faint);
}
.side-toggle {
  flex: none;
  width: 22px;
  height: 22px;
  border: none;
  border-radius: 5px;
  background: transparent;
  color: var(--mdt-text-faint);
  cursor: pointer;
  display: flex;
  align-items: center;
  justify-content: center;
}
.side-toggle:hover { background: var(--mdt-bg-hover); color: var(--mdt-text); }
.side-toggle svg { width: 14px; height: 14px; }

/* Collapsed, a sidebar keeps a narrow strip so the way back is always visible. */
.side-stub {
  display: none;
  height: var(--mdt-header-h);
  align-items: center;
  justify-content: center;
  border-bottom: 1px solid var(--mdt-border);
}
.side.collapsed { width: 30px; }
.side.collapsed > .side-head, .side.collapsed > .rail-list, .side.collapsed > .hlist { display: none; }
.side.collapsed > .side-stub { display: flex; }

/*
 * Narrow enough and a sidebar stops earning its width, so it leaves entirely — a collapsed strip
 * would only be a control that cannot be used. The table picker in the Data toolbar is what keeps
 * tables reachable while the rail is away.
 */
@container mdt-panel (max-width: 600px) {
  .rail { display: none; }
}
@container mdt-panel (max-width: 450px) {
  .crumb-meta { display: none; }
}
@container mdt-console (max-width: 620px) {
  .history { display: none; }
}
@container mdt-console (max-width: 540px) {
  .hint { display: none; }
}

/* --- explorer ------------------------------------------------------------------------------- */

.explorer-main { flex: 1; display: flex; flex-direction: column; min-width: 0; min-height: 0; }
.explorer-body { flex: 1; display: flex; min-height: 0; min-width: 0; }
.explorer-body > .grid { flex: 1; min-width: 0; }

.rail { width: 210px; border-right: 1px solid var(--mdt-border); }
.rail-search {
  flex: 1;
  min-width: 0;
  font: inherit;
  font-family: var(--mdt-mono);
  font-size: 11.5px;
  height: 22px;
  padding: 0 7px;
  border-radius: 5px;
  color: var(--mdt-text);
  background: var(--mdt-bg-code);
  border: 1px solid var(--mdt-border);
}
.rail-list { flex: 1; overflow: auto; padding-bottom: 10px; }
.rail-group {
  font-size: 10.5px;
  text-transform: uppercase;
  letter-spacing: 0.07em;
  color: var(--mdt-text-faint);
  padding: 8px 12px 4px;
}
.rail-empty { padding: 12px; font-size: 12px; color: var(--mdt-text-faint); }

/* Expanding and opening are separate targets: a table can be inspected without being loaded. */
.tnode { display: flex; align-items: stretch; width: 100%; color: var(--mdt-text-secondary); }
.tnode-toggle {
  flex: none;
  width: 22px;
  border: none;
  background: transparent;
  color: var(--mdt-text-secondary);
  cursor: pointer;
  font-size: 13px;
  line-height: 1;
  padding: 0;
}
.tnode-toggle:hover { color: var(--mdt-text); background: var(--mdt-bg-hover); }
.tnode-open {
  display: flex;
  align-items: center;
  gap: 6px;
  flex: 1;
  min-width: 0;
  padding: 4px 10px 4px 2px;
  border: none;
  background: transparent;
  cursor: pointer;
  font-size: 12.5px;
  color: inherit;
  text-align: left;
}
.tnode-open:hover { background: var(--mdt-bg-hover); }
.tnode.on { background: var(--mdt-accent-bg); color: var(--mdt-accent); }
.tnode-icon { display: flex; flex: none; color: var(--mdt-text-faint); }
.tnode-icon svg { width: 14px; height: 14px; stroke-width: 1.6; }
.tnode-open:hover .tnode-icon { color: var(--mdt-text-secondary); }
.tnode.on .tnode-icon { color: var(--mdt-accent); }
.tnode-name { font-family: var(--mdt-mono); font-size: 12px; flex: 1; overflow: hidden; text-overflow: ellipsis; }
.tnode-meta { font-family: var(--mdt-mono); font-size: 10.5px; color: var(--mdt-text-faint); }
.tnode.on .tnode-meta { color: inherit; opacity: 0.7; }
.tnode-badge {
  font-family: var(--mdt-mono);
  font-size: 9.5px;
  padding: 1px 4px;
  border-radius: 4px;
  background: var(--mdt-warn-bg);
  color: var(--mdt-warn);
}
.tnode-badge.view { background: var(--mdt-accent-bg); color: var(--mdt-accent); }

.cols { padding: 1px 0 6px; }
.col {
  display: flex;
  align-items: center;
  gap: 6px;
  width: 100%;
  padding: 2.5px 10px 2.5px 26px;
  border: none;
  background: transparent;
  cursor: pointer;
  font-family: var(--mdt-mono);
  font-size: 11.5px;
  color: var(--mdt-text-secondary);
  text-align: left;
}
.col:hover { background: var(--mdt-bg-hover); color: var(--mdt-text); }
.col-name { flex: 1; overflow: hidden; text-overflow: ellipsis; }
.col-type { font-size: 10.5px; color: var(--mdt-text-faint); }
.col-key { font-size: 9.5px; color: var(--mdt-warn); }
.col-badge {
  font-size: 9px;
  padding: 0 4px;
  border-radius: 4px;
  background: var(--mdt-bg-active);
  color: var(--mdt-text-faint);
}
.index-group {
  padding: 6px 10px 2px 26px;
  font-size: 9.5px;
  text-transform: uppercase;
  letter-spacing: 0.07em;
  color: var(--mdt-text-faint);
}
.index {
  display: grid;
  grid-template-columns: minmax(0, 1fr) auto auto;
  align-items: center;
  column-gap: 5px;
  row-gap: 1px;
  width: 100%;
  padding: 2.5px 10px 2.5px 26px;
  border: none;
  background: transparent;
  cursor: pointer;
  font-family: var(--mdt-mono);
  font-size: 10.5px;
  color: var(--mdt-text-secondary);
  text-align: left;
}
.index:hover { background: var(--mdt-bg-hover); color: var(--mdt-text); }
.index.static { cursor: default; }
.index.static:hover { background: transparent; color: var(--mdt-text-secondary); }
.index-name, .index-key { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.index-name { grid-column: 1; }
.index-key { grid-column: 1 / -1; grid-row: 2; color: var(--mdt-text-faint); }
.index-badge {
  flex: none;
  padding: 1px 4px;
  border-radius: 4px;
  font-size: 9px;
  background: var(--mdt-accent-bg);
  color: var(--mdt-accent);
}
.index-badge.building { background: var(--mdt-warn-bg); color: var(--mdt-warn); }
.index-badge.invalid { background: var(--mdt-danger-bg); color: var(--mdt-danger); }

/* The crumb gives way first on a narrow toolbar, so the row actions never clip off the edge. */
.crumb-meta {
  min-width: 0;
  flex: 0 1 auto;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  font-family: var(--mdt-mono);
  font-size: 11px;
  color: var(--mdt-text-faint);
}
.toolbar > .btn, .toolbar > select { flex: none; }
.table-picker { max-width: 180px; }

.filters {
  flex: none;
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
  padding: 6px 10px;
  border-bottom: 1px solid var(--mdt-border);
  background: var(--mdt-bg-secondary);
}
.chips { display: contents; }
.chip-text { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.chip {
  max-width: 40ch;
  display: inline-flex;
  align-items: center;
  gap: 4px;
  font-family: var(--mdt-mono);
  font-size: 11px;
  background: var(--mdt-bg);
  border: 1px solid var(--mdt-border-strong);
  border-radius: 6px;
  padding: 2px 4px 2px 8px;
  color: var(--mdt-text-secondary);
}
.chip-x {
  border: none;
  background: transparent;
  color: var(--mdt-text-faint);
  cursor: pointer;
  font-size: 13px;
  line-height: 1;
  padding: 0 3px;
  border-radius: 4px;
}
.chip-x:hover { background: var(--mdt-bg-active); color: var(--mdt-danger); }
.btn.mini { height: 22px; font-size: 11px; padding: 0 8px; }
.btn.mini.on { background: var(--mdt-accent-bg); border-color: var(--mdt-accent); color: var(--mdt-accent); }
.btn.mini.on::before { content: ""; width: 6px; height: 6px; border-radius: 50%; background: currentColor; }
.btn.dashed { border-style: dashed; color: var(--mdt-text-faint); }
.filter-editor { display: flex; align-items: center; gap: 4px; flex-wrap: wrap; }
select.mini, input.mini {
  height: 22px;
  font: inherit;
  font-family: var(--mdt-mono);
  font-size: 11px;
  padding: 0 5px;
  border-radius: 5px;
  color: var(--mdt-text);
  background: var(--mdt-bg);
  border: 1px solid var(--mdt-border-strong);
}
input.mini.value { width: 110px; }
.filter-error { font-size: 11px; color: var(--mdt-danger); }

/* --- grid ----------------------------------------------------------------------------------- */

.grid { flex: 1; display: flex; flex-direction: column; min-height: 0; overflow: hidden; }
.grid-head {
  position: sticky;
  top: 0;
  z-index: 1;
  display: grid;
  background: var(--mdt-bg);
  border-bottom: 1px solid var(--mdt-border-strong);
}
.grid-th {
  display: flex;
  min-width: 0;
  font-family: var(--mdt-mono);
  font-size: 11.5px;
  font-weight: 500;
  color: var(--mdt-text-secondary);
  white-space: nowrap;
  overflow: hidden;
}
.grid-th-label {
  flex: 1;
  min-width: 0;
  display: flex;
  align-items: baseline;
  gap: 5px;
  padding: 6px 10px;
  font: inherit;
  color: inherit;
  text-align: left;
  background: transparent;
  border: none;
  overflow: hidden;
}
button.grid-th-label { cursor: pointer; }
button.grid-th-label:focus-visible { outline-offset: -2px; }
.grid-th.sortable { cursor: pointer; }
.grid-th.sortable:hover { background: var(--mdt-bg-hover); color: var(--mdt-text); }
.grid-th.sorted { color: var(--mdt-text); }
.grid-name { overflow: hidden; text-overflow: ellipsis; }
.grid-type { font-size: 10px; color: var(--mdt-text-faint); font-weight: 400; }
.grid-sort { color: var(--mdt-accent); font-size: 10px; }
/* The trailing edge of every header is a drag target; it shows itself on hover and while dragged. */
.grid-th { position: relative; }
.grid-resize {
  position: absolute;
  top: 0;
  right: 0;
  width: 8px;
  height: 100%;
  cursor: col-resize;
  touch-action: none;
  z-index: 1;
}
/* The header clips its overflow, so the handle sits wholly inside it with its line on the edge. */
.grid-resize::after {
  content: "";
  position: absolute;
  top: 6px;
  bottom: 6px;
  right: 0;
  width: 1px;
  background: var(--mdt-border);
}
.grid-resize:hover::after, .grid-resize.dragging::after { background: var(--mdt-accent); width: 2px; }

/* The padding keeps a cell that keyboard focus scrolls to from landing under the sticky header. */
.grid-viewport { flex: 1; overflow: auto; min-height: 0; scroll-padding-top: 31px; }
.grid-surface { position: relative; width: max-content; min-width: 100%; }
.grid-sizer { position: relative; }
.grid-row {
  position: absolute;
  top: 0;
  left: 0;
  width: 100%;
  height: 26px;
  display: grid;
  border-bottom: 1px solid var(--mdt-border);
}
.grid-row:hover { background: var(--mdt-bg-hover); }
/*
 * A key in the first column stays put while a wide table scrolls sideways. It needs an opaque
 * background to cover the cells sliding under it, so the row's translucent tints are layered over
 * the panel colour rather than inherited.
 */
.grid-th.pinned, .cell.pinned {
  position: sticky;
  left: 0;
  z-index: 1;
  background: var(--mdt-bg);
  box-shadow: inset -1px 0 0 var(--mdt-border);
}
.grid-row:hover > .cell.pinned {
  background: linear-gradient(var(--mdt-bg-hover), var(--mdt-bg-hover)) var(--mdt-bg);
}
.grid-row.sel > .cell.pinned {
  background: linear-gradient(var(--mdt-accent-bg), var(--mdt-accent-bg)) var(--mdt-bg);
}
.grid-th.pinned { z-index: 2; }
.grid-th.pinned.sortable:hover {
  background: linear-gradient(var(--mdt-bg-hover), var(--mdt-bg-hover)) var(--mdt-bg);
}
.cell {
  padding: 0 10px;
  font-family: var(--mdt-mono);
  font-size: 11.5px;
  line-height: 25px;
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  color: var(--mdt-text);
}
/* Inset, so the neighbouring cells and rows, painted later, cannot cover the focus ring. */
.cell:focus-visible { outline-offset: -2px; }
.grid-row.sel { background: var(--mdt-accent-bg); }
.grid-row.sel:hover { background: var(--mdt-accent-bg); }
.grid-row.editing { background: var(--mdt-bg); z-index: 2; border-bottom-color: transparent; }
.cell-edit { position: relative; display: flex; align-items: center; padding: 0 4px; }
.cell-input {
  width: 100%;
  font: inherit;
  font-family: var(--mdt-mono);
  font-size: 11.5px;
  padding: 2px 5px;
  color: var(--mdt-text);
  background: var(--mdt-bg);
  border: 1.5px solid var(--mdt-accent);
  border-radius: 4px;
  box-shadow: 0 0 0 3px var(--mdt-accent-bg);
}
.cell-input:focus { outline: none; }

/* Anchored to the row's end, so a 90px numeric column still has somewhere to put them. */
.cell-actions {
  position: absolute;
  left: 100%;
  top: 0;
  height: 100%;
  padding-left: 4px;
  display: flex;
  align-items: center;
  gap: 3px;
}
.cell-action {
  width: 20px;
  height: 20px;
  border: 1px solid var(--mdt-border-strong);
  border-radius: 5px;
  background: var(--mdt-bg);
  color: var(--mdt-text-secondary);
  cursor: pointer;
  display: flex;
  align-items: center;
  justify-content: center;
}
.cell-action svg { width: 12px; height: 12px; }
.cell-action:hover { background: var(--mdt-bg-hover); color: var(--mdt-text); }
.cell-action.save { border-color: var(--mdt-accent); color: var(--mdt-accent); }
.cell-action.save:hover { background: var(--mdt-accent-bg); }

.cell.number { text-align: right; font-variant-numeric: tabular-nums; }
/*
 * A real NULL and the four-letter string that spells it were both rendered as the word NULL,
 * separated only by italics — a distinction that disappears at a glance. The tint carries it
 * instead, so the difference does not depend on noticing a slant.
 */
.cell.null > span {
  font-style: italic;
  font-size: 10px;
  letter-spacing: 0.04em;
  padding: 1px 5px;
  border-radius: 4px;
  background: var(--mdt-bg-active);
  color: var(--mdt-text-secondary);
}
.cell.null { color: var(--mdt-text-faint); }
.cell.boolean { color: var(--mdt-text-secondary); }
.grid-message { padding: 18px 12px; font-size: 12.5px; color: var(--mdt-text-faint); }

/* --- editing -------------------------------------------------------------------------------- */

.banner {
  flex: none;
  padding: 6px 11px;
  background: var(--mdt-warn-bg);
  color: var(--mdt-warn);
  font-size: 11.5px;
  border-bottom: 1px solid var(--mdt-border);
}

.insert-sheet {
  position: absolute;
  inset: 0;
  z-index: 3;
  display: flex;
  flex-direction: column;
  background: var(--mdt-bg);
}
.explorer-main { position: relative; }
.insert-head { padding: 10px 12px 6px; border-bottom: 1px solid var(--mdt-border); }
.insert-title { margin: 0; font-size: 13px; font-weight: 600; }
.insert-fields {
  flex: 1;
  overflow: auto;
  padding: 10px 12px;
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(200px, 1fr));
  gap: 8px 12px;
  align-content: start;
}
.insert-field { display: flex; flex-direction: column; gap: 3px; }
.insert-label { display: flex; align-items: baseline; gap: 6px; }
.insert-name { font-family: var(--mdt-mono); font-size: 11.5px; }
.insert-type { font-family: var(--mdt-mono); font-size: 10px; color: var(--mdt-text-faint); }
.insert-input {
  font: inherit;
  font-family: var(--mdt-mono);
  font-size: 11.5px;
  padding: 4px 7px;
  border-radius: 5px;
  color: var(--mdt-text);
  background: var(--mdt-bg-code);
  border: 1px solid var(--mdt-border-strong);
}
.insert-generated {
  font-family: var(--mdt-mono);
  font-size: 11px;
  padding: 4px 7px;
  border-radius: 5px;
  color: var(--mdt-text-faint);
  background: var(--mdt-bg-secondary);
  border: 1px dashed var(--mdt-border);
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.insert-error {
  flex: none;
  padding: 6px 12px;
  background: var(--mdt-danger-bg);
  color: var(--mdt-danger);
  font-family: var(--mdt-mono);
  font-size: 11.5px;
}
.insert-foot {
  flex: none;
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 8px 12px;
  border-top: 1px solid var(--mdt-border);
  background: var(--mdt-bg-secondary);
}
.insert-note { font-size: 11px; color: var(--mdt-text-faint); }

.toolbar {
  flex: none;
  display: flex;
  align-items: center;
  gap: 8px;
  height: var(--mdt-header-h);
  padding: 0 10px;
  border-bottom: 1px solid var(--mdt-border);
}

/* An explicit height rather than padding, so every control sits centred in a 33px header row. */
.btn {
  height: var(--mdt-control-h);
  font-size: 12px;
  line-height: 1;
  color: var(--mdt-text-secondary);
  background: transparent;
  border: 1px solid var(--mdt-border-strong);
  border-radius: 6px;
  padding: 0 10px;
  cursor: pointer;
  display: inline-flex;
  align-items: center;
  gap: 5px;
  white-space: nowrap;
}
.btn:hover { background: var(--mdt-bg-hover); color: var(--mdt-text); }
.btn svg { width: 12px; height: 12px; }
.btn.primary { background: var(--mdt-accent); border-color: var(--mdt-accent); color: #ffffff; }
.btn.primary:hover { filter: brightness(1.07); color: #ffffff; }
.btn.danger { color: var(--mdt-danger); border-color: var(--mdt-danger); }
.btn.danger:hover { background: var(--mdt-danger-bg); }
.btn:disabled { opacity: 0.45; cursor: not-allowed; }
.hint { font-family: var(--mdt-mono); font-size: 10.5px; color: var(--mdt-text-faint); }

.console { display: flex; min-height: 0; container: mdt-console / inline-size; }
.console-main { flex: 1; display: flex; flex-direction: column; min-width: 0; min-height: 0; }

.editor-slot { flex: none; min-height: 60px; display: flex; overflow: hidden; }

.subtabs {
  flex: none;
  display: flex;
  align-items: center;
  gap: 2px;
  padding: 0 8px;
  height: 26px;
  border-bottom: 1px solid var(--mdt-border);
}
.subtab {
  height: 20px;
  font-size: 11.5px;
  padding: 0 8px;
  border: none;
  border-radius: 5px;
  background: transparent;
  color: var(--mdt-text-secondary);
  cursor: pointer;
}
.subtab:hover { background: var(--mdt-bg-hover); }
.subtab.on { background: var(--mdt-bg-active); color: var(--mdt-text); }
.result-actions { display: flex; align-items: center; gap: 4px; }
.result-actions .btn.mini { height: 20px; font-size: 10.5px; padding: 0 7px; }
.statusbar .btn.mini { height: 18px; font-size: 10px; padding: 0 6px; }

.rows-panel { flex: 1; display: flex; flex-direction: column; min-height: 0; min-width: 0; }
.plan-view { flex: 1; overflow: auto; min-height: 0; }
.plan-meta {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 6px;
  padding: 6px 12px;
  border-bottom: 1px solid var(--mdt-border);
  background: var(--mdt-bg-secondary);
  font-family: var(--mdt-mono);
  font-size: 11px;
  color: var(--mdt-text-secondary);
}
.plan {
  margin: 0;
  padding: 10px 12px;
  font-family: var(--mdt-mono);
  font-size: 11.5px;
  line-height: 1.6;
  color: var(--mdt-text);
  white-space: pre;
}

/* The divider is a hairline with a taller target around it, so it is easy to grab but not loud. */
.splitter {
  flex: none;
  height: 7px;
  margin-top: -3px;
  position: relative;
  cursor: ns-resize;
  touch-action: none;
  z-index: 1;
}
.splitter::after {
  content: "";
  position: absolute;
  left: 0;
  right: 0;
  top: 3px;
  height: 1px;
  background: var(--mdt-border);
}
.splitter:hover::after, .splitter.dragging::after { background: var(--mdt-accent); height: 2px; }
.editor-slot > * { flex: 1; min-width: 0; }

.editor {
  width: 100%;
  resize: none;
  border: none;
  padding: 10px 12px;
  background: var(--mdt-bg);
  color: var(--mdt-text);
  font-family: var(--mdt-mono);
  font-size: 12.5px;
  line-height: 1.6;
  tab-size: 2;
}
.editor:focus { outline: none; box-shadow: inset 0 0 0 2px var(--mdt-accent-bg); }

/* --- history ---------------------------------------------------------------------------------- */

.history { width: 214px; border-left: 1px solid var(--mdt-border); }
.hclear {
  border: none;
  background: transparent;
  color: var(--mdt-text-faint);
  cursor: pointer;
  font-size: 10.5px;
  text-transform: none;
  letter-spacing: 0;
  padding: 2px 5px;
  border-radius: 4px;
}
.hclear:hover { background: var(--mdt-bg-hover); color: var(--mdt-text); }
.hlist { flex: 1; overflow: auto; min-height: 0; }
.hgroup {
  padding: 8px 10px 3px;
  font-size: 9.5px;
  text-transform: uppercase;
  letter-spacing: 0.07em;
  color: var(--mdt-text-faint);
}
.hrow { display: flex; align-items: stretch; border-bottom: 1px solid var(--mdt-border); }
.hrow > .hitem { flex: 1; min-width: 0; border-bottom: none; }
.hstar {
  flex: none;
  width: 24px;
  border: none;
  background: transparent;
  color: var(--mdt-text-faint);
  cursor: pointer;
  font-size: 12px;
}
.hstar:hover { color: var(--mdt-warn); background: var(--mdt-bg-hover); }
.hstar.on { color: var(--mdt-warn); }
.hempty { padding: 12px 10px; font-size: 11.5px; color: var(--mdt-text-faint); line-height: 1.5; }
.hitem {
  display: flex;
  flex-direction: column;
  gap: 3px;
  width: 100%;
  padding: 6px 10px;
  border: none;
  border-bottom: 1px solid var(--mdt-border);
  background: transparent;
  cursor: pointer;
  text-align: left;
}
.hitem:hover { background: var(--mdt-bg-hover); }
.hitem.on { background: var(--mdt-accent-bg); }
.hsql {
  font-family: var(--mdt-mono);
  font-size: 10.5px;
  color: var(--mdt-text);
  white-space: nowrap;
  overflow: hidden;
  text-overflow: ellipsis;
  max-width: 100%;
}
.hmeta {
  display: flex;
  align-items: baseline;
  gap: 6px;
  font-family: var(--mdt-mono);
  font-size: 9.5px;
  color: var(--mdt-text-faint);
}
/* The outcome gives way; the age never wraps, so a long error message cannot break the line. */
.houtcome { flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.hmeta > span:last-child { flex: none; white-space: nowrap; }
.hitem.failed .houtcome { color: var(--mdt-danger); }

.notice {
  flex: none;
  display: flex;
  align-items: flex-start;
  gap: 8px;
  padding: 7px 12px;
  border-bottom: 1px solid var(--mdt-border);
  font-family: var(--mdt-mono);
  font-size: 11.5px;
  white-space: pre-wrap;
  word-break: break-word;
}
.notice.error { background: var(--mdt-danger-bg); color: var(--mdt-danger); }
.notice.blocked { background: var(--mdt-warn-bg); color: var(--mdt-warn); }
.notice.done { background: var(--mdt-ok-bg); color: var(--mdt-ok); }
.notice svg { width: 13px; height: 13px; flex: none; margin-top: 2px; }

.statusbar {
  flex: none;
  display: flex;
  align-items: center;
  gap: 12px;
  padding: 5px 10px;
  border-top: 1px solid var(--mdt-border);
  background: var(--mdt-bg-secondary);
  font-family: var(--mdt-mono);
  font-size: 10.5px;
  color: var(--mdt-text-faint);
}

.grip {
  position: absolute;
  right: 1px;
  bottom: 1px;
  width: 16px;
  height: 16px;
  display: flex;
  align-items: center;
  justify-content: center;
  color: var(--mdt-text-faint);
  cursor: nwse-resize;
  touch-action: none;
}
.grip svg { width: 12px; height: 12px; }
.panel.inline .grip { display: none; }

/*
 * Invisible strips over each boundary. They sit just inside the panel so the whole edge is a
 * target without the window needing a visible frame; the corner grip stays as the obvious one.
 */
.resize-edge { position: absolute; touch-action: none; z-index: 4; }
.resize-n, .resize-s { left: 8px; right: 8px; height: 6px; cursor: ns-resize; }
.resize-e, .resize-w { top: 8px; bottom: 8px; width: 6px; cursor: ew-resize; }
.resize-n { top: 0; }
.resize-s { bottom: 0; }
.resize-e { right: 0; }
.resize-w { left: 0; }
.resize-ne, .resize-nw, .resize-sw { width: 12px; height: 12px; }
.resize-ne { top: 0; right: 0; cursor: nesw-resize; }
.resize-nw { top: 0; left: 0; cursor: nwse-resize; }
.resize-sw { bottom: 0; left: 0; cursor: nesw-resize; }
.panel.inline .resize-edge { display: none; }

/* --- context menu, row detail, storage ------------------------------------------------------ */

.menu {
  position: absolute;
  z-index: 5;
  min-width: 200px;
  max-width: 320px;
  padding: 4px;
  background: var(--mdt-bg);
  border: 1px solid var(--mdt-border-strong);
  border-radius: 8px;
  box-shadow: var(--mdt-shadow);
  display: flex;
  flex-direction: column;
}
.menu:focus { outline: none; }
.menu-item {
  display: flex;
  align-items: baseline;
  gap: 8px;
  width: 100%;
  padding: 5px 9px;
  border: none;
  border-radius: 5px;
  background: transparent;
  text-align: left;
  font-size: 12px;
  color: var(--mdt-text);
  cursor: pointer;
}
.menu-item:hover, .menu-item:focus-visible { background: var(--mdt-bg-hover); outline: none; }
.menu-item.danger { color: var(--mdt-danger); }
.menu-hint {
  flex: 1;
  min-width: 0;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
  text-align: right;
  font-family: var(--mdt-mono);
  font-size: 10.5px;
  color: var(--mdt-text-faint);
}

.detail { width: 280px; border-left: 1px solid var(--mdt-border); }
.detail-body { flex: 1; overflow: auto; padding: 6px 10px 12px; }
.detail-actions { display: flex; gap: 4px; padding: 4px 0 8px; }
.detail-field { padding: 5px 0; border-bottom: 1px solid var(--mdt-border); }
.detail-label { display: flex; align-items: center; gap: 6px; font-family: var(--mdt-mono); font-size: 11px; }
.detail-name { color: var(--mdt-text-secondary); }
.detail-type { font-size: 10px; color: var(--mdt-text-faint); }
.detail-value {
  margin: 3px 0 0;
  font-family: var(--mdt-mono);
  font-size: 11.5px;
  line-height: 1.5;
  white-space: pre-wrap;
  word-break: break-word;
  color: var(--mdt-text);
}
.detail-value.null { color: var(--mdt-text-faint); font-style: italic; }
.detail-relation {
  display: flex;
  align-items: center;
  gap: 6px;
  padding: 3px 0;
  font-family: var(--mdt-mono);
  font-size: 11px;
  color: var(--mdt-text-secondary);
}
/* Too narrow for the sidebar, so its toggle goes too: a pressed button showing nothing misleads. */
@container mdt-panel (max-width: 760px) {
  .detail, .detail-toggle { display: none; }
}

.storage { flex: 1; display: flex; flex-direction: column; min-height: 0; }
.storage-body { flex: 1; overflow: auto; padding: 6px 12px 14px; display: flex; flex-direction: column; gap: 10px; }
.diag-metrics, .diag-tools { display: flex; flex-direction: column; gap: 10px; }
.storage-section { display: flex; flex-direction: column; gap: 4px; }
.storage-section .index-group { padding: 4px 0 2px; }
.plate-key.wide { width: 190px; color: var(--mdt-text-secondary); }
.diag-section-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; flex-wrap: wrap; }
.diag-pill {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  font-family: var(--mdt-mono);
  font-size: 10.5px;
  font-weight: 500;
  padding: 1.5px 7px;
  border-radius: 5px;
  background: var(--mdt-bg-hover);
  color: var(--mdt-text-secondary);
}
.diag-pill.ok { background: var(--mdt-ok-bg); color: var(--mdt-ok); }
.diag-pill.warn { background: var(--mdt-warn-bg); color: var(--mdt-warn); }
.diag-pill.danger { background: var(--mdt-danger-bg); color: var(--mdt-danger); }
.diag-meter-wrap { padding: 8px 10px; border-bottom: 1px solid var(--mdt-border); }
.diag-meter {
  position: relative;
  height: 8px;
  width: 100%;
  border-radius: 999px;
  background: var(--mdt-bg-active);
  overflow: hidden;
}
.diag-meter-fill { height: 100%; border-radius: 999px; background: var(--mdt-accent); transition: width 120ms ease-out; }
.diag-meter-fill.ok { background: var(--mdt-ok); }
.diag-meter-fill.warn { background: var(--mdt-warn); }
.diag-meter-fill.danger { background: var(--mdt-danger); }
.diag-meter-peak {
  position: absolute;
  top: 0;
  bottom: 0;
  width: 2px;
  background: var(--mdt-text);
  opacity: 0.7;
  transform: translateX(-1px);
}
.diag-queues { display: flex; flex-wrap: wrap; gap: 5px; }
.diag-queue {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 1px 6px;
  border-radius: 4px;
  background: var(--mdt-bg);
  border: 1px solid var(--mdt-border);
  font-size: 10.5px;
  color: var(--mdt-text-secondary);
}
.diag-queue.active {
  background: var(--mdt-warn-bg);
  border-color: var(--mdt-warn);
  color: var(--mdt-warn);
}
.diag-queue-val { font-weight: 600; color: var(--mdt-text); }
.diag-queue.active .diag-queue-val { color: inherit; }
.diag-actions {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
  padding: 6px 10px;
  background: var(--mdt-bg-code);
  border: 1px solid var(--mdt-border);
  border-radius: 7px;
}
.diag-toggle {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  font-size: 11.5px;
  color: var(--mdt-text-secondary);
  cursor: pointer;
  user-select: none;
}
.diag-checkbox { margin: 0; accent-color: var(--mdt-accent); cursor: pointer; }
.diag-readonly-note { font-family: var(--mdt-mono); font-size: 10.5px; color: var(--mdt-warn); }
.diag-result { display: flex; flex-direction: column; gap: 6px; }
.diag-card { display: flex; flex-direction: column; gap: 5px; }
.diag-card-head { display: flex; align-items: center; justify-content: space-between; gap: 8px; flex-wrap: wrap; }
.diag-card-title { font-size: 11.5px; font-weight: 500; color: var(--mdt-text-secondary); }
.diag-subhead { font-size: 10.5px; text-transform: uppercase; letter-spacing: 0.06em; color: var(--mdt-text-secondary); margin-top: 4px; }
.diag-index-row { align-items: center; }
.diag-text-danger { color: var(--mdt-danger); }
.diag-issues {
  margin: 0;
  padding: 7px 10px 7px 24px;
  background: var(--mdt-danger-bg);
  color: var(--mdt-danger);
  border: 1px solid var(--mdt-border);
  border-radius: 7px;
  font-family: var(--mdt-mono);
  font-size: 11px;
  display: flex;
  flex-direction: column;
  gap: 3px;
}
.diag-error {
  padding: 7px 10px;
  border-radius: 7px;
  background: var(--mdt-danger-bg);
  color: var(--mdt-danger);
  font-family: var(--mdt-mono);
  font-size: 11.5px;
  word-break: break-word;
}
@container mdt-panel (max-width: 480px) {
  .storage .plate-row { flex-direction: column; gap: 2px; }
  .plate-key.wide { width: auto; }
}

.scrim {
  position: absolute;
  inset: 0;
  z-index: 2;
  display: flex;
  align-items: center;
  justify-content: center;
  padding: 16px;
  background: rgba(15, 15, 15, 0.3);
}

/* A long statement scrolls inside the prompt; the title, the count, and the buttons stay in view. */
.dialog {
  width: 100%;
  max-width: 440px;
  max-height: 100%;
  display: flex;
  flex-direction: column;
  background: var(--mdt-bg);
  border: 1px solid var(--mdt-border-strong);
  border-radius: 10px;
  box-shadow: var(--mdt-shadow);
  overflow: hidden;
}
.dialog h2 { margin: 0; font-size: 14px; font-weight: 600; }
.dialog-head { display: flex; align-items: center; gap: 9px; padding: 13px 16px 0; }
.dialog-body {
  padding: 10px 16px 14px;
  display: flex;
  flex-direction: column;
  gap: 10px;
  min-height: 0;
  overflow: auto;
}
.dialog-head, .dialog-foot { flex: none; }
.dialog-body > .plate { flex: none; }
.dialog-body > .plate.statement { max-height: 220px; overflow: auto; }
.dialog-warning {
  display: flex;
  gap: 7px;
  align-items: flex-start;
  font-size: 12px;
  color: var(--mdt-danger);
}
.dialog-warning svg { width: 13px; height: 13px; flex: none; margin-top: 2px; }

.plate {
  background: var(--mdt-bg-code);
  border: 1px solid var(--mdt-border);
  border-radius: 7px;
  font-family: var(--mdt-mono);
  font-size: 11.5px;
  overflow: hidden;
}
.plate-row { display: flex; gap: 10px; padding: 5px 10px; border-bottom: 1px solid var(--mdt-border); }
.plate-row:last-child { border-bottom: none; }
.plate-key { width: 74px; flex: none; color: var(--mdt-text-faint); }
.plate-value { flex: 1; word-break: break-word; }
.plate pre {
  margin: 0;
  padding: 8px 10px;
  white-space: pre-wrap;
  word-break: break-word;
  font: inherit;
}

.dialog-foot {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 10px 16px;
  border-top: 1px solid var(--mdt-border);
  background: var(--mdt-bg-secondary);
}
.dialog-note { font-size: 11px; color: var(--mdt-text-faint); }

@media (prefers-reduced-motion: reduce) {
  * { transition: none !important; animation: none !important; }
}
`;
