// HTTP calls to the WebServer. Everything goes through /api (proxied by Vite
// in dev and by nginx in compose).
import type { MatchStatus, MatchSummary, Snapshot, Stats } from "./types";

export const API = "/api";

async function getJSON<T>(path: string): Promise<T> {
  const res = await fetch(API + path);
  if (!res.ok) {
    const body = await res.json().catch(() => ({}));
    throw new Error(body.error ?? `HTTP ${res.status}`);
  }
  return res.json() as Promise<T>;
}

export const listMatches = (status?: MatchStatus) =>
  getJSON<MatchSummary[]>("/matches" + (status ? `?status=${status}` : ""));

export const getMatch = (id: string) => getJSON<Snapshot>(`/matches/${id}`);

export const getStats = (id: string) => getJSON<Stats>(`/matches/${id}/stats`);

export const matchStreamURL = (id: string) => `${API}/matches/${id}/events`;

export const allEventsURL = `${API}/events`;
