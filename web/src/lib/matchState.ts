// Applies live events to a snapshot, in the browser.
//
// Same rules as Snapshot.Apply in Go (pkg/livestate), plus gap detection:
// events must arrive with sequence = last_sequence + 1. Anything older is a
// duplicate; anything newer means we missed something and must reload.
import type { MatchEvent, MatchStatus, Snapshot } from "./types";

export const MAX_RECENT_EVENTS = 20;

export type ApplyResult =
  | { kind: "applied"; snapshot: Snapshot }
  | { kind: "duplicate" }
  | { kind: "gap"; expected: number; received: number };

const statusAfter: Partial<Record<MatchEvent["type"], MatchStatus>> = {
  MATCH_SCHEDULED: "scheduled",
  MATCH_STARTED: "live",
  HALF_TIME: "half_time",
  SECOND_HALF_STARTED: "live",
  MATCH_FINISHED: "finished",
};

export function applyEvent(s: Snapshot, e: MatchEvent): ApplyResult {
  if (e.sequence <= s.last_sequence) return { kind: "duplicate" };
  if (e.sequence !== s.last_sequence + 1) {
    return { kind: "gap", expected: s.last_sequence + 1, received: e.sequence };
  }

  // Copy what we change: React state must not be mutated.
  const next: Snapshot = {
    ...s,
    clock: { ...s.clock },
    cards: { ...s.cards },
    status: statusAfter[e.type] ?? s.status,
    minute: e.minute,
    last_sequence: e.sequence,
    recent_events: [...s.recent_events, e].slice(-MAX_RECENT_EVENTS),
  };

  const home = e.team === "home";
  switch (e.type) {
    case "MATCH_STARTED":
      next.clock = startPeriod(1, 0, e);
      break;
    case "SECOND_HALF_STARTED":
      next.clock = startPeriod(2, 45, e);
      break;
    case "HALF_TIME":
    case "MATCH_FINISHED":
      next.clock.running = false;
      break;
    case "GOAL":
      if (home) next.home_score++;
      else next.away_score++;
      break;
    case "YELLOW_CARD":
      if (home) next.cards.home_yellow++;
      else next.cards.away_yellow++;
      break;
    case "RED_CARD":
      if (home) next.cards.home_red++;
      else next.cards.away_red++;
      break;
  }
  return { kind: "applied", snapshot: next };
}

function startPeriod(period: number, baseMinute: number, e: MatchEvent) {
  const rate = (e.payload as { clock_rate?: number } | undefined)?.clock_rate;
  return {
    running: true,
    period,
    base_minute: baseMinute,
    period_started_at: e.occurred_at,
    clock_rate: rate && rate > 0 ? rate : 1,
  };
}
