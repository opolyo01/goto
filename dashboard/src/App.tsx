import { useCallback, useEffect, useRef, useState } from "react";
import {
  COURIER_SIM_BASE,
  RESTAURANT_SIM_BASE,
  fetchActivity,
  fetchLoadStatus,
  fetchSimStats,
  subscribeToStream,
  type LoadGenStatus,
  type OrderEvent,
  type SimStats,
  type StatsSnapshot,
} from "./api";
import { ActivityFeed } from "./components/ActivityFeed";
import { Controls } from "./components/Controls";
import { HealthPanel } from "./components/HealthPanel";
import { StageFunnel } from "./components/StageFunnel";
import { StatTile } from "./components/StatTile";
import { ThroughputChart } from "./components/ThroughputChart";

function fmtSeconds(s: number | null): string {
  if (s === null) return "—";
  if (s < 90) return `${Math.round(s)}s`;
  return `${(s / 60).toFixed(1)}m`;
}

export default function App() {
  const [stats, setStats] = useState<StatsSnapshot | null>(null);
  const [events, setEvents] = useState<OrderEvent[]>([]);
  const [connected, setConnected] = useState(false);
  const [restaurant, setRestaurant] = useState<SimStats | null>(null);
  const [courier, setCourier] = useState<SimStats | null>(null);
  const [loadStatus, setLoadStatus] = useState<LoadGenStatus | null>(null);
  const eventBuffer = useRef<OrderEvent[]>([]);

  const refreshSideChannels = useCallback(async () => {
    const [activity, r, c, l] = await Promise.allSettled([
      fetchActivity(30),
      fetchSimStats(RESTAURANT_SIM_BASE),
      fetchSimStats(COURIER_SIM_BASE),
      fetchLoadStatus(),
    ]);
    if (activity.status === "fulfilled") setEvents(activity.value.events);
    if (r.status === "fulfilled") setRestaurant(r.value);
    if (c.status === "fulfilled") setCourier(c.value);
    if (l.status === "fulfilled") setLoadStatus(l.value);
  }, []);

  useEffect(() => {
    refreshSideChannels();
    const interval = setInterval(refreshSideChannels, 3000);
    return () => clearInterval(interval);
  }, [refreshSideChannels]);

  useEffect(() => {
    const unsubscribe = subscribeToStream({
      onOpen: () => setConnected(true),
      onError: () => setConnected(false),
      onStats: (snapshot) => setStats(snapshot),
      onOrderEvent: (raw) => {
        const evt = raw as { orderId: string; fromStatus: string | null; toStatus: string; detail?: string };
        eventBuffer.current = [
          {
            id: Date.now() + Math.random(),
            order_id: evt.orderId,
            from_status: evt.fromStatus,
            to_status: evt.toStatus,
            detail: evt.detail ?? null,
            worker_id: null,
            created_at: new Date().toISOString(),
          },
          ...eventBuffer.current,
        ].slice(0, 30);
        setEvents(eventBuffer.current);
      },
    });
    return unsubscribe;
  }, []);

  const stageCounts = stats?.stageCounts;

  return (
    <div className="app">
      <div className="topbar">
        <div>
          <h1>Order Pipeline — Operations</h1>
          <div className="subtitle">Live view of the dinner-rush pipeline: ingestion → fulfillment → delivery</div>
        </div>
        <span className="conn-pill">
          <span className={`dot ${connected ? "good" : "critical"}`} />
          {connected ? "live" : "reconnecting…"}
        </span>
      </div>

      <div className="grid kpi-row">
        <StatTile label="In flight" value={(stats?.inFlight ?? 0).toLocaleString()} />
        <StatTile label="Delivered" value={(stats?.delivered ?? 0).toLocaleString()} tone="good" />
        <StatTile label="Failed" value={(stats?.failed ?? 0).toLocaleString()} tone={stats?.failed ? "critical" : "default"} />
        <StatTile label="Avg fulfillment time" value={fmtSeconds(stats?.avgFulfillmentSeconds ?? null)} />
        <StatTile label="Queue lag" value={(stats?.queue.lag ?? 0).toLocaleString()} sub={`${stats?.queue.activeWorkers ?? 0} workers active`} />
        <StatTile label="Total orders" value={(stats?.totalOrders ?? 0).toLocaleString()} />
      </div>

      <div className="grid main-grid" style={{ marginBottom: 14 }}>
        <ThroughputChart buckets={stats?.throughput ?? []} />
        {stageCounts && <StageFunnel stageCounts={stageCounts} />}
      </div>

      <div className="grid main-grid" style={{ marginBottom: 14 }}>
        <ActivityFeed events={events} onChanged={refreshSideChannels} />
        <div className="grid" style={{ gap: 14 }}>
          <Controls status={loadStatus} onChanged={refreshSideChannels} />
          <HealthPanel restaurant={restaurant} courier={courier} queue={stats?.queue ?? null} onChanged={refreshSideChannels} />
        </div>
      </div>

      <div className="footer-note">Order Pipeline take-home — FastAPI + LangGraph + Kafka + Postgres, single-machine docker-compose.</div>
    </div>
  );
}
