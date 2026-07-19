const HOST = window.location.hostname;

export const API_BASE = `${window.location.protocol}//${HOST}:4000`;
export const LOAD_GEN_BASE = `${window.location.protocol}//${HOST}:4003`;
export const RESTAURANT_SIM_BASE = `${window.location.protocol}//${HOST}:4001`;
export const COURIER_SIM_BASE = `${window.location.protocol}//${HOST}:4002`;

export const ALL_STAGES = [
  "PLACED",
  "CONFIRMED",
  "PREPARING",
  "READY",
  "OUT_FOR_DELIVERY",
  "DELIVERED",
  "CANCELLED",
  "FAILED",
] as const;

export type Stage = (typeof ALL_STAGES)[number];

export interface ThroughputBucket {
  bucket: string;
  placed: number;
  delivered: number;
  failed: number;
  cancelled: number;
}

export interface QueueStatus {
  lag: number;
  partitions: number;
  activeWorkers: number;
}

export interface StatsSnapshot {
  at: string;
  stageCounts: Record<Stage, number>;
  totalOrders: number;
  inFlight: number;
  delivered: number;
  failed: number;
  cancelled: number;
  avgFulfillmentSeconds: number | null;
  queue: QueueStatus;
  throughput: ThroughputBucket[];
}

export interface OrderEvent {
  id: number;
  order_id: string;
  from_status: string | null;
  to_status: string;
  detail: string | null;
  worker_id: string | null;
  created_at: string;
  order_status?: string;
  customer_id?: string;
  restaurant_id?: string;
  ai_diagnosis?: FailureDiagnosis | null;
  ai_model?: string | null;
  ai_diagnosed_at?: string | null;
}

export interface FailureDiagnosis {
  category:
    | "transient_downstream"
    | "persistent_downstream"
    | "invalid_order_data"
    | "workflow_bug"
    | "infrastructure"
    | "unknown";
  summary: string;
  likely_cause: string;
  evidence: string[];
  recommended_action: string;
  retry_recommended: boolean;
  confidence: number;
}

export interface SimStats {
  service: string;
  requestCount: number;
  successCount: number;
  failureCount: number;
  dedupedCount: number;
  outage: boolean;
  outageForced: boolean;
  outageRemainingMs: number | null;
  failureRateOverride: number | null;
  p50LatencyMs: number;
  p95LatencyMs: number;
}

export interface LoadGenStatus {
  running: boolean;
  ratePerSecond: number;
  burstMultiplier: number;
  burstActive: boolean;
  burstRemainingMs: number;
  effectiveRatePerSecond: number;
  totalSent: number;
  totalErrors: number;
}

async function json<T>(res: Response): Promise<T> {
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
  return res.json();
}

export async function fetchMetrics(): Promise<StatsSnapshot> {
  return json(await fetch(`${API_BASE}/metrics`));
}

export async function fetchActivity(limit = 40): Promise<{ events: OrderEvent[] }> {
  return json(await fetch(`${API_BASE}/activity?limit=${limit}`));
}

export async function fetchSimStats(base: string): Promise<SimStats> {
  return json(await fetch(`${base}/metrics`));
}

export async function fetchLoadStatus(): Promise<LoadGenStatus> {
  return json(await fetch(`${LOAD_GEN_BASE}/status`));
}

export async function setLoadRate(ratePerSecond: number): Promise<LoadGenStatus> {
  return json(await fetch(`${LOAD_GEN_BASE}/control?ratePerSecond=${ratePerSecond}`, { method: "POST" }));
}

export async function setLoadRunning(running: boolean): Promise<LoadGenStatus> {
  return json(await fetch(`${LOAD_GEN_BASE}/control?running=${running}`, { method: "POST" }));
}

export async function triggerDinnerRush(multiplier = 8, durationMs = 30000): Promise<LoadGenStatus> {
  return json(
    await fetch(`${LOAD_GEN_BASE}/dinner-rush?multiplier=${multiplier}&durationMs=${durationMs}`, {
      method: "POST",
    })
  );
}

export async function setChaosOutage(base: string, enabled: boolean, durationMs?: number): Promise<void> {
  await fetch(`${base}/chaos/outage`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ enabled, durationMs }),
  });
}

export async function retryOrder(orderId: string): Promise<void> {
  await fetch(`${API_BASE}/orders/${orderId}/retry`, { method: "POST" });
}

export function subscribeToStream(handlers: {
  onStats?: (snapshot: StatsSnapshot) => void;
  onOrderEvent?: (event: unknown) => void;
  onOpen?: () => void;
  onError?: () => void;
}): () => void {
  const source = new EventSource(`${API_BASE}/stream`);
  if (handlers.onOpen) source.addEventListener("open", handlers.onOpen);
  if (handlers.onError) source.addEventListener("error", handlers.onError);
  source.addEventListener("stats", (evt) => {
    handlers.onStats?.(JSON.parse((evt as MessageEvent).data));
  });
  source.addEventListener("order-event", (evt) => {
    handlers.onOrderEvent?.(JSON.parse((evt as MessageEvent).data));
  });
  return () => source.close();
}
