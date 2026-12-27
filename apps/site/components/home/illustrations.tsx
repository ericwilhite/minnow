import type { ReactNode } from "react";

/** Each diagram shares the minnow’s pixel grid. Only the marked layers respond to scrolling. */
function Water({ children }: { children: ReactNode }) {
  return (
    <svg data-diagram="" aria-hidden="true" viewBox="0 0 144 96" shapeRendering="crispEdges">
      <g fill="#3da8c7" opacity=".55">
        <path d="M13 56h2v2h-2zM126 29h1v1h-1zM30 9h2v2h-2zM125 67h2v2h-2zM98 87h1v1h-1zM38 81h1v1h-1zM115 12h2v2h-2zM5 33h1v1H5z" />
        <path d="M20 20h2v2h2v2h-2v2h-2v-2h-2v-2h2zM131 50h1v2h2v1h-2v2h-1v-2h-2v-1h2z" />
      </g>
      {children}
    </svg>
  );
}

function Block({ x, y, lit }: { x: number; y: number; lit: boolean }) {
  return (
    <g transform={`translate(${String(x)} ${String(y)})`}>
      <path fill={lit ? "#21d7b5" : "#14638c"} d="M0 0l10 5v7L0 7z" />
      <path fill={lit ? "#119982" : "#0e426a"} d="M10 5 20 0v7l-10 5z" />
      <path fill={lit ? "#adffdf" : "#4fb2cf"} d="M0 0 10-5 20 0 10 5z" />
      <path fill={lit ? "#edfff5" : "#80e0e5"} d="M0 0l10 5v1L0 1z" />
    </g>
  );
}

export function Columns() {
  return (
    <Water>
      <path fill="#072541" stroke="#1e6381" d="m17 54 50-25 60 30-50 25z" />
      <path
        stroke="#134463"
        d="m27 49 60 30M37 44l60 30M47 39l60 30M57 34l60 30m-90-11 50-25M37 64l50-25M47 69l50-25M57 74l50-25M67 79l50-25"
      />
      {[0, 1, 2, 3].map((column) => (
        <g data-motion={column === 2 ? "lift" : undefined} key={column}>
          {[0, 1, 2, 3].map((row) => (
            <Block
              key={row}
              x={28 + column * 20}
              y={45 + column * 9 - row * 9 - (column === 2 ? 14 : 0)}
              lit={column === 2}
            />
          ))}
        </g>
      ))}
      <path
        transform="translate(-4 -2)"
        fill="#ffbf73"
        d="M80 5h4v5h4v2h-2v2h-2v2h-4v-2h-2v-2h-2v-2h4z"
      />
    </Water>
  );
}

function WindowFrame({ x, y }: { x: number; y: number }) {
  return (
    <g transform={`translate(${String(x)} ${String(y)})`}>
      <path fill="#082842" stroke="#419cbe" strokeWidth="2" d="M0 0h44v32H0z" />
      <path fill="#19557a" d="M1 1h42v6H1z" />
      <path fill="#ffb773" d="M4 3h2v2H4zM8 3h2v2H8z" />
      <path fill="#50e7cf" d="M6 25v-8h5v8zM15 25V13h5v12zM24 25V16h5v9zM33 25V10h5v15z" />
    </g>
  );
}

export function SharedTabs() {
  return (
    <Water>
      <WindowFrame x={18} y={13} />
      <WindowFrame x={82} y={13} />
      <path
        data-motion="share"
        d="M40 46v21h64V46"
        stroke="#56e6d0"
        strokeWidth="1.5"
        strokeDasharray="3 2"
        fill="none"
      />
      <path fill="#ffd081" d="M38 56h4v4h-4zM102 51h4v4h-4z" />
      {[72, 64, 56].map((y) => (
        <g key={y} transform={`translate(56 ${String(y)})`}>
          <path d="M0 0h32v7h-3v2h-5v1H8V9H3V7H0z" fill="#0ca990" stroke="#06334a" />
          <path d="M3-2h5v-1h16v1h5v1h3v2h-3v1h-5v1H8V2H3V1H0v-2h3z" fill="#98ffe1" />
          <path fill="#68efd1" d="M6 3h3v5H6z" />
        </g>
      ))}
    </Water>
  );
}

export function LiveQuery() {
  return (
    <Water>
      <g stroke="#277c94" fill="none">
        {[15, 25, 35, 43].map((r) => (
          <circle key={r} cx="72" cy="48" r={r} opacity={1 - r / 56} />
        ))}
        <path opacity=".65" d="M72 6v84M30 48h84M42 18l60 60M42 78l60-60" strokeDasharray="2 2" />
      </g>
      <g data-motion="sweep">
        <path fill="#22d4b6" opacity=".16" d="M72 48V5a43 43 0 0 1 37 21z" />
        <path d="M72 48l37-22" stroke="#54d5c5" />
      </g>
      <path
        d="M12 61h22v-8h14v5h10V43h14v9h15V34h14"
        fill="none"
        stroke="#58f7cc"
        strokeWidth="3"
      />
      <path fill="#99ffe7" d="M32 51h5v5h-5zM56 41h5v5h-5zM85 32h5v5h-5z" />
      <path fill="#ffb563" d="M98 30h8v8h-8zM80 19h3v3h-3zM56 71h3v3h-3z" />
      <path fill="#fff2be" d="M100 32h4v4h-4z" />
    </Water>
  );
}

export function Search() {
  return (
    <Water>
      {[17, 31, 45, 59, 73].map((y, i) => (
        <g key={y} transform={`translate(27 ${String(y)})`}>
          <path fill="#23698a" d="M0 0h6v6H0zM11 1h17v4H11zM32 1h20v4H32zM56 1h13v4H56z" />
          <rect x={73} y={1} width={16 - i * 3} height={4} fill="#4996ae" />
          {i % 2 === 0 ? (
            <rect x={i === 0 ? 32 : 11} y="1" width="14" height="4" fill="#ffbd73" />
          ) : null}
        </g>
      ))}
      <g data-motion="scan">
        <path d="m91 58 23 23" stroke="#087f87" strokeWidth="9" />
        <path d="m91 56 23 23" stroke="#35d9bc" strokeWidth="5" />
        <circle cx="76" cy="43" r="23" fill="#082e4a" stroke="#42d7c2" strokeWidth="4" />
        <path d="M59 37v-4h2v-3h3v-2h3v-2h5v-2" stroke="#bcfff2" strokeWidth="2" fill="none" />
        <path fill="#4688a7" d="M57 42h6v6h-6zM89 42h6v6h-6zM62 52h22v4H62zM76 34h13v4H76z" />
        <path fill="#ffd186" d="M67 42h19v6H67z" />
      </g>
    </Water>
  );
}

export function Compatibility() {
  return (
    <Water>
      <path d="M24 16h82v58H24z" fill="#0a3451" stroke="#428ba9" strokeWidth="2" />
      <path d="M25 17h80v8H25z" fill="#165476" />
      <path d="M30 20h3v2h-3zM36 20h3v2h-3zM42 20h3v2h-3z" fill="#7adddc" />
      <path d="M33 32h18v4H33zM33 49h12v4H33zM33 57h15v4H33z" fill="#57f2cc" />
      <path
        d="M55 32h12v4H55zM41 40h8v4h-8zM53 40h29v4H53zM49 49h18v4H49zM52 57h11v4H52z"
        fill="#76bbd9"
      />
      <path d="M71 32h15v4H71zM68 57h9v4h-9z" fill="#ffbc76" />
      <g data-motion="verify">
        <path d="M85 44h34v34H85z" fill="#075760" stroke="#3de0bd" strokeWidth="2" />
        {[49, 59, 69].map((y) => (
          <g key={y} transform={`translate(90 ${String(y)})`}>
            <path fill="#aeffe2" d="M0 2h2v2h2V2h2V0h2v4H6v2H4v2H2V6H0z" />
            <path fill="#42cbba" d="M12 3h12v3H12z" />
          </g>
        ))}
      </g>
    </Water>
  );
}
