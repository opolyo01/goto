import type { Stage } from "../api";

const ACTIVE_STAGES: { key: Stage; label: string }[] = [
  { key: "PLACED", label: "Placed" },
  { key: "CONFIRMED", label: "Confirmed" },
  { key: "PREPARING", label: "Preparing" },
  { key: "READY", label: "Ready" },
  { key: "OUT_FOR_DELIVERY", label: "Out for delivery" },
];

// Ordinal ramp (single hue, light -> dark) walking the pipeline stages in
// order -- this is the documented use of the sequential hue for discrete
// ordered marks (funnel stages / tiers), not a magnitude encoding.
const ORDINAL_STEPS = ["#86b6ef", "#5598e7", "#2a78d6", "#1c5cab", "#184f95"];

interface Props {
  stageCounts: Record<Stage, number>;
}

const BAR_HEIGHT = 22;
const GAP = 14;
const LABEL_WIDTH = 130;
const VALUE_WIDTH = 48;

export function StageFunnel({ stageCounts }: Props) {
  const max = Math.max(1, ...ACTIVE_STAGES.map((s) => stageCounts[s.key] ?? 0));
  const chartWidth = 420;
  const height = ACTIVE_STAGES.length * (BAR_HEIGHT + GAP) - GAP;

  return (
    <div className="panel">
      <div className="panel-title">Orders in flight, by stage</div>
      <svg width="100%" viewBox={`0 0 ${LABEL_WIDTH + chartWidth + VALUE_WIDTH} ${height}`} role="img" aria-label="Order count per pipeline stage">
        {ACTIVE_STAGES.map((stage, i) => {
          const count = stageCounts[stage.key] ?? 0;
          const y = i * (BAR_HEIGHT + GAP);
          const barW = Math.max((count / max) * chartWidth, count > 0 ? 6 : 0);
          return (
            <g key={stage.key}>
              <text x={LABEL_WIDTH - 10} y={y + BAR_HEIGHT / 2 + 4} textAnchor="end" className="axis-label">
                {stage.label}
              </text>
              <rect x={LABEL_WIDTH} y={y} width={chartWidth} height={BAR_HEIGHT} fill="var(--gridline)" opacity={0.4} rx={4} />
              <rect
                x={LABEL_WIDTH}
                y={y}
                width={barW}
                height={BAR_HEIGHT}
                fill={ORDINAL_STEPS[i]}
                rx={4}
              />
              <text x={LABEL_WIDTH + chartWidth + 10} y={y + BAR_HEIGHT / 2 + 4} className="bar-value-label">
                {count.toLocaleString()}
              </text>
            </g>
          );
        })}
      </svg>
    </div>
  );
}
