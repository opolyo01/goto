import { useState } from "react";
import { setLoadRate, setLoadRunning, triggerDinnerRush, type LoadGenStatus } from "../api";

interface Props {
  status: LoadGenStatus | null;
  onChanged: () => void;
}

export function Controls({ status, onChanged }: Props) {
  const [rate, setRate] = useState(2);

  return (
    <div className="panel">
      <div className="panel-title">Load generator</div>
      <div className="controls-row">
        <label>
          Base rate: {rate}/sec
          <input
            type="range"
            min={0}
            max={20}
            step={1}
            value={rate}
            onChange={async (e) => {
              const v = Number(e.target.value);
              setRate(v);
              await setLoadRate(v);
              onChanged();
            }}
          />
        </label>
        <button
          className="btn"
          onClick={async () => {
            await setLoadRunning(!(status?.running ?? true));
            onChanged();
          }}
        >
          {status?.running ? "Pause" : "Resume"}
        </button>
        <button
          className="btn primary"
          onClick={async () => {
            await triggerDinnerRush(8, 30000);
            onChanged();
          }}
        >
          🔥 Cause dinner rush
        </button>
      </div>
      <div className="sim-metrics">
        <span>effective rate {status?.effectiveRatePerSecond ?? "—"}/sec</span>
        <span>{status?.burstActive ? `burst active (${Math.round((status.burstRemainingMs ?? 0) / 1000)}s left)` : "steady state"}</span>
        <span>sent {status?.totalSent ?? "—"}</span>
        <span>errors {status?.totalErrors ?? "—"}</span>
      </div>
    </div>
  );
}
