interface Props {
  label: string;
  value: string;
  sub?: string;
  tone?: "default" | "good" | "critical";
}

export function StatTile({ label, value, sub, tone = "default" }: Props) {
  return (
    <div className="panel stat-tile">
      <div className="label">{label}</div>
      <div className={`value${tone !== "default" ? ` ${tone}` : ""}`}>{value}</div>
      {sub && <div className="sub">{sub}</div>}
    </div>
  );
}
