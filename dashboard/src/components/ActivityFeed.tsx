import { retryOrder, type OrderEvent } from "../api";

interface Props {
  events: OrderEvent[];
  onChanged: () => void;
}

function timeAgo(iso: string): string {
  const seconds = Math.max(0, (Date.now() - new Date(iso).getTime()) / 1000);
  if (seconds < 60) return `${Math.round(seconds)}s ago`;
  if (seconds < 3600) return `${Math.round(seconds / 60)}m ago`;
  return `${Math.round(seconds / 3600)}h ago`;
}

export function ActivityFeed({ events, onChanged }: Props) {
  return (
    <div className="panel">
      <div className="panel-title">Recent activity</div>
      <table className="activity">
        <thead>
          <tr>
            <th>Order</th>
            <th>Transition</th>
            <th>Detail</th>
            <th>When</th>
            <th />
          </tr>
        </thead>
        <tbody>
          {events.slice(0, 25).map((e) => (
            <tr key={e.id}>
              <td className="mono">{e.order_id.slice(0, 8)}</td>
              <td>
                <span className={`badge ${e.to_status}`}>{e.to_status}</span>
              </td>
              <td style={{ color: "var(--text-secondary)", maxWidth: 320 }}>{e.detail}</td>
              <td className="mono">{timeAgo(e.created_at)}</td>
              <td>
                {e.order_status === "FAILED" && (
                  <button
                    className="btn"
                    onClick={async () => {
                      await retryOrder(e.order_id);
                      onChanged();
                    }}
                  >
                    Retry
                  </button>
                )}
              </td>
            </tr>
          ))}
          {events.length === 0 && (
            <tr>
              <td colSpan={5} style={{ color: "var(--text-muted)" }}>
                No activity yet — start the load generator to see orders flow.
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
}
