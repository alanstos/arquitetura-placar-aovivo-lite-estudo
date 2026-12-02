// The match clock is computed in the browser from the snapshot marks; the
// server never sends ticks:
//
//   match seconds = base_minute * 60 + (now - period_started_at) * clock_rate
import type { Snapshot } from "./types";

const pad = (n: number) => String(n).padStart(2, "0");

/** Text shown in the clock, e.g. "23:41", "45+2'", "Intervalo". */
export function clockLabel(s: Snapshot, nowMs: number): string {
  switch (s.status) {
    case "scheduled":
      return "--:--";
    case "half_time":
      return "Intervalo";
    case "finished":
      return "Encerrado";
  }
  const c = s.clock;
  if (!c.running || !c.period_started_at) return `${s.minute}'`;

  const elapsedMs = Math.max(0, nowMs - Date.parse(c.period_started_at));
  const total = c.base_minute * 60 + Math.floor((elapsedMs / 1000) * c.clock_rate);
  const minute = Math.floor(total / 60);

  // Stoppage time: past 45' (first half) or 90' (second half).
  const limit = c.period === 1 ? 45 : 90;
  if (minute >= limit) return `${limit}+${minute - limit + 1}'`;
  return `${pad(minute)}:${pad(total % 60)}`;
}
