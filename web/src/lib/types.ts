// Types mirroring the WebServer JSON (pkg/events and pkg/livestate in Go).

export type EventType =
  | "MATCH_SCHEDULED"
  | "MATCH_STARTED"
  | "GOAL"
  | "YELLOW_CARD"
  | "RED_CARD"
  | "HALF_TIME"
  | "SECOND_HALF_STARTED"
  | "MATCH_FINISHED";

export type Team = "home" | "away";

export type MatchStatus = "scheduled" | "live" | "half_time" | "finished";

export interface MatchEvent {
  schema_version: number;
  event_id: string;
  match_id: string;
  sequence: number;
  type: EventType;
  minute: number;
  occurred_at: string;
  team?: Team;
  player?: string;
  payload?: unknown;
}

export interface Clock {
  running: boolean;
  period: number; // 0 before kickoff, 1 or 2
  base_minute: number; // 0 in the first half, 45 in the second
  period_started_at?: string;
  clock_rate: number; // match seconds per real second
}

export interface Cards {
  home_yellow: number;
  home_red: number;
  away_yellow: number;
  away_red: number;
}

export interface Snapshot {
  match_id: string;
  home_team: string;
  away_team: string;
  kickoff_at: string;
  status: MatchStatus;
  home_score: number;
  away_score: number;
  minute: number;
  clock: Clock;
  cards: Cards;
  last_sequence: number;
  recent_events: MatchEvent[]; // oldest first
  source?: "redis" | "postgres";
}

export interface MatchSummary {
  match_id: string;
  home_team: string;
  away_team: string;
  kickoff_at: string;
  status: MatchStatus;
  home_score: number;
  away_score: number;
  updated_at: string;
}

export interface Scorer {
  player: string;
  goals: number;
  minutes: number[];
}

export interface TeamStats {
  goals: number;
  first_half_goals: number;
  second_half_goals: number;
  yellow_cards: number;
  red_cards: number;
  scorers: Scorer[];
}

export interface Stats {
  match_id: string;
  home_team: string;
  away_team: string;
  status: MatchStatus;
  home_score: number;
  away_score: number;
  home: TeamStats;
  away: TeamStats;
  timeline: MatchEvent[];
}
