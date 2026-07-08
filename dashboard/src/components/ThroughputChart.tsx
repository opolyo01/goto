import { useMemo, useRef, useState } from "react";
import type { ThroughputBucket } from "../api";

interface Props {
  buckets: ThroughputBucket[];
}

const SERIES = [
  { key: "placed" as const, label: "Placed", color: "var(--series-blue)" },
  { key: "delivered" as const, label: "Delivered", color: "var(--status-good)" },
  { key: "failed" as const, label: "Failed", color: "var(--status-critical)" },
];

const WIDTH = 640;
const HEIGHT = 220;
const PAD_LEFT = 36;
const PAD_BOTTOM = 22;
const PAD_TOP = 20;

export function ThroughputChart({ buckets }: Props) {
  const svgRef = useRef<SVGSVGElement>(null);
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  const data = buckets.slice(-15);
  const max = Math.max(1, ...data.flatMap((b) => [b.placed, b.delivered, b.failed]));
  const plotW = WIDTH - PAD_LEFT - 10;
  const plotH = HEIGHT - PAD_TOP - PAD_BOTTOM;

  const xFor = (i: number) => PAD_LEFT + (data.length <= 1 ? 0 : (i / (data.length - 1)) * plotW);
  const yFor = (v: number) => PAD_TOP + plotH - (v / max) * plotH;

  const paths = useMemo(() => {
    return SERIES.map((s) => {
      const d = data
        .map((b, i) => `${i === 0 ? "M" : "L"} ${xFor(i).toFixed(1)} ${yFor(b[s.key]).toFixed(1)}`)
        .join(" ");
      return { ...s, d };
    });
  }, [data]);

  function onMove(e: React.MouseEvent<SVGSVGElement>) {
    if (!svgRef.current || data.length === 0) return;
    const rect = svgRef.current.getBoundingClientRect();
    const relX = ((e.clientX - rect.left) / rect.width) * WIDTH;
    let closest = 0;
    let closestDist = Infinity;
    data.forEach((_, i) => {
      const dist = Math.abs(xFor(i) - relX);
      if (dist < closestDist) {
        closestDist = dist;
        closest = i;
      }
    });
    setHoverIdx(closest);
  }

  const hovered = hoverIdx !== null ? data[hoverIdx] : null;
  const yTicks = [0, 0.5, 1].map((f) => Math.round(max * f));

  return (
    <div className="panel" style={{ position: "relative" }}>
      <div className="panel-title">Throughput (per minute, last 15 min)</div>
      <svg
        ref={svgRef}
        width="100%"
        viewBox={`0 0 ${WIDTH} ${HEIGHT}`}
        role="img"
        aria-label="Orders placed, delivered, and failed per minute"
        onMouseMove={onMove}
        onMouseLeave={() => setHoverIdx(null)}
      >
        {yTicks.map((t) => (
          <g key={t}>
            <line x1={PAD_LEFT} x2={WIDTH - 10} y1={yFor(t)} y2={yFor(t)} stroke="var(--gridline)" strokeWidth={1} />
            <text x={PAD_LEFT - 6} y={yFor(t) + 3} textAnchor="end" className="axis-label">
              {t}
            </text>
          </g>
        ))}
        <line x1={PAD_LEFT} x2={WIDTH - 10} y1={PAD_TOP + plotH} y2={PAD_TOP + plotH} stroke="var(--baseline)" strokeWidth={1} />

        {paths.map((p) => (
          <path key={p.key} d={p.d} fill="none" stroke={p.color} strokeWidth={2} strokeLinejoin="round" strokeLinecap="round" />
        ))}

        {hoverIdx !== null && (
          <line
            x1={xFor(hoverIdx)}
            x2={xFor(hoverIdx)}
            y1={PAD_TOP}
            y2={PAD_TOP + plotH}
            stroke="var(--baseline)"
            strokeWidth={1}
            strokeDasharray="3,3"
          />
        )}
        {hoverIdx !== null &&
          SERIES.map((s) => (
            <circle
              key={s.key}
              cx={xFor(hoverIdx)}
              cy={yFor(data[hoverIdx][s.key])}
              r={4}
              fill={s.color}
              stroke="var(--surface-1)"
              strokeWidth={2}
            />
          ))}
      </svg>

      {hovered && (
        <div
          className="chart-tooltip"
          style={{
            left: `${Math.min((xFor(hoverIdx!) / WIDTH) * 100, 78)}%`,
            top: 8,
          }}
        >
          <div style={{ color: "var(--text-secondary)", marginBottom: 4 }}>
            {new Date(hovered.bucket).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })}
          </div>
          {SERIES.map((s) => (
            <div key={s.key} style={{ display: "flex", justifyContent: "space-between", gap: 12 }}>
              <span>{s.label}</span>
              <strong>{hovered[s.key]}</strong>
            </div>
          ))}
        </div>
      )}

      <div className="legend">
        {SERIES.map((s) => (
          <span className="legend-item" key={s.key}>
            <span className="legend-swatch" style={{ background: s.color }} />
            {s.label}
          </span>
        ))}
      </div>
    </div>
  );
}
