import type { MatchEvent, MatchStatus } from "./types";

export const statusLabel: Record<MatchStatus, string> = {
  scheduled: "Agendada",
  live: "Ao vivo",
  half_time: "Intervalo",
  finished: "Encerrada",
};

export const isLive = (s: MatchStatus) => s === "live" || s === "half_time";

export function formatKickoff(iso: string) {
  return new Date(iso).toLocaleString("pt-BR", {
    day: "2-digit",
    month: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
  });
}

const eventInfo: Record<MatchEvent["type"], { icon: string; text: string }> = {
  MATCH_SCHEDULED: { icon: "📅", text: "Partida agendada" },
  MATCH_STARTED: { icon: "▶️", text: "Início de jogo" },
  GOAL: { icon: "⚽", text: "Gol" },
  YELLOW_CARD: { icon: "🟨", text: "Cartão amarelo" },
  RED_CARD: { icon: "🟥", text: "Cartão vermelho" },
  HALF_TIME: { icon: "⏸️", text: "Intervalo" },
  SECOND_HALF_STARTED: { icon: "▶️", text: "Início do 2º tempo" },
  MATCH_FINISHED: { icon: "🏁", text: "Fim de jogo" },
};

/** Icon and text of a timeline entry, e.g. "⚽ Gol — Rafael Lima (Aurora FC)". */
export function describeEvent(e: MatchEvent, homeTeam: string, awayTeam: string) {
  const info = eventInfo[e.type];
  const team = e.team === "home" ? homeTeam : e.team === "away" ? awayTeam : "";
  const who = [e.player, team && `(${team})`].filter(Boolean).join(" ");
  return { icon: info.icon, text: who ? `${info.text} — ${who}` : info.text };
}
