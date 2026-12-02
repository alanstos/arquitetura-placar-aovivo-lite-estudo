import { describe, expect, it } from "vitest";
import { clockLabel } from "./clock";
import { applyEvent } from "./matchState";
import type { MatchEvent, Snapshot } from "./types";

const kickoff = "2026-12-02T20:00:00Z";

function snapshot(over: Partial<Snapshot> = {}): Snapshot {
  return {
    match_id: "m",
    home_team: "Home FC",
    away_team: "Away FC",
    kickoff_at: kickoff,
    status: "scheduled",
    home_score: 0,
    away_score: 0,
    minute: 0,
    clock: { running: false, period: 0, base_minute: 0, clock_rate: 1 },
    cards: { home_yellow: 0, home_red: 0, away_yellow: 0, away_red: 0 },
    last_sequence: 1,
    recent_events: [],
    ...over,
  };
}

function ev(sequence: number, type: MatchEvent["type"], extra: Partial<MatchEvent> = {}): MatchEvent {
  return {
    schema_version: 1,
    event_id: `e${sequence}`,
    match_id: "m",
    sequence,
    type,
    minute: 0,
    occurred_at: kickoff,
    ...extra,
  };
}

function applyAll(s: Snapshot, events: MatchEvent[]) {
  for (const e of events) {
    const r = applyEvent(s, e);
    if (r.kind !== "applied") throw new Error(`event ${e.sequence}: ${r.kind}`);
    s = r.snapshot;
  }
  return s;
}

describe("applyEvent", () => {
  it("builds the match state like the Go Snapshot.Apply", () => {
    const s = applyAll(snapshot(), [
      ev(2, "MATCH_STARTED", { payload: { clock_rate: 60 } }),
      ev(3, "GOAL", { team: "home", minute: 23 }),
      ev(4, "YELLOW_CARD", { team: "away", minute: 30 }),
      ev(5, "HALF_TIME", { minute: 45 }),
    ]);
    expect(s.status).toBe("half_time");
    expect(s.home_score).toBe(1);
    expect(s.cards.away_yellow).toBe(1);
    expect(s.clock.running).toBe(false);
    expect(s.clock.clock_rate).toBe(60);
    expect(s.last_sequence).toBe(5);
    expect(s.recent_events.map((e) => e.sequence)).toEqual([2, 3, 4, 5]);
  });

  it("ignores duplicates and does not mutate the input", () => {
    const s = snapshot({ last_sequence: 3, home_score: 1 });
    expect(applyEvent(s, ev(3, "GOAL", { team: "home" })).kind).toBe("duplicate");
    expect(applyEvent(s, ev(2, "GOAL", { team: "home" })).kind).toBe("duplicate");

    const r = applyEvent(s, ev(4, "GOAL", { team: "away" }));
    expect(r.kind).toBe("applied");
    expect(s.away_score).toBe(0); // original untouched
  });

  it("reports a gap instead of applying out of order", () => {
    const r = applyEvent(snapshot({ last_sequence: 3 }), ev(5, "GOAL", { team: "home" }));
    expect(r).toEqual({ kind: "gap", expected: 4, received: 5 });
  });
});

describe("clockLabel", () => {
  const start = Date.parse(kickoff);
  const running = (period: number, base: number, rate: number) =>
    snapshot({
      status: "live",
      clock: { running: true, period, base_minute: base, period_started_at: kickoff, clock_rate: rate },
    });

  it("runs from the period start mark", () => {
    expect(clockLabel(running(1, 0, 1), start + 23 * 60_000 + 41_000)).toBe("23:41");
    // 60x: one real second is one match minute.
    expect(clockLabel(running(1, 0, 60), start + 10_000)).toBe("10:00");
    expect(clockLabel(running(2, 45, 60), start + 5_000)).toBe("50:00");
  });

  it("shows stoppage time", () => {
    expect(clockLabel(running(1, 0, 60), start + 46_500)).toBe("45+2'");
    expect(clockLabel(running(2, 45, 60), start + 45_000)).toBe("90+1'");
  });

  it("shows the state when the clock is stopped", () => {
    expect(clockLabel(snapshot({ status: "half_time" }), start)).toBe("Intervalo");
    expect(clockLabel(snapshot({ status: "finished" }), start)).toBe("Encerrado");
    expect(clockLabel(snapshot(), start)).toBe("--:--");
  });
});
