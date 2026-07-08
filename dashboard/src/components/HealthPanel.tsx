import { COURIER_SIM_BASE, RESTAURANT_SIM_BASE, setChaosOutage, type QueueStatus, type SimStats } from "../api";

interface Props {
  restaurant: SimStats | null;
  courier: SimStats | null;
  queue: QueueStatus | null;
  onChanged: () => void;
}

function successRate(s: SimStats | null): string {
  if (!s || s.requestCount === 0) return "—";
  return `${Math.round((s.successCount / s.requestCount) * 100)}%`;
}

function SimRow({ name, base, stats, onChanged }: { name: string; base: string; stats: SimStats | null; onChanged: () => void }) {
  const outage = stats?.outage ?? false;
  return (
    <div className="sim-row">
      <div>
        <div className="sim-name">
          <span className={`dot ${stats ? (outage ? "critical" : "good") : "muted"}`} />
          {name}
        </div>
        <div className="sim-metrics">
          <span>success {successRate(stats)}</span>
          <span>p50 {stats ? `${stats.p50LatencyMs}ms` : "—"}</span>
          <span>p95 {stats ? `${stats.p95LatencyMs}ms` : "—"}</span>
          <span>deduped {stats?.dedupedCount ?? 0}</span>
        </div>
      </div>
      <button
        className={`btn ${outage ? "primary" : "danger"}`}
        onClick={async () => {
          await setChaosOutage(base, !outage, outage ? undefined : 20000);
          onChanged();
        }}
      >
        {outage ? "Restore service" : "Break for 20s"}
      </button>
    </div>
  );
}

export function HealthPanel({ restaurant, courier, queue, onChanged }: Props) {
  return (
    <div className="panel">
      <div className="panel-title">Downstream system health</div>
      <SimRow name="Restaurant system" base={RESTAURANT_SIM_BASE} stats={restaurant} onChanged={onChanged} />
      <SimRow name="Courier system" base={COURIER_SIM_BASE} stats={courier} onChanged={onChanged} />
      <div className="sim-row" style={{ borderBottom: "none" }}>
        <div>
          <div className="sim-name">
            <span className={`dot ${queue ? (queue.activeWorkers > 0 ? "good" : "critical") : "muted"}`} />
            Pipeline workers
          </div>
          <div className="sim-metrics">
            <span>active {queue?.activeWorkers ?? "—"}</span>
            <span>queue lag {queue?.lag ?? "—"}</span>
            <span>partitions {queue?.partitions ?? "—"}</span>
          </div>
        </div>
      </div>
    </div>
  );
}
