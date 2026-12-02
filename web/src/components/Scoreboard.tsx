import { clockLabel } from "../lib/clock";
import { formatKickoff, statusLabel } from "../lib/format";
import { useNow } from "../lib/hooks";
import type { Snapshot } from "../lib/types";

function Cards({ yellow, red }: { yellow: number; red: number }) {
  return (
    <div className="cards">
      {Array.from({ length: yellow }, (_, i) => (
        <span key={`y${i}`} className="card-icon yellow" title="Cartão amarelo" />
      ))}
      {Array.from({ length: red }, (_, i) => (
        <span key={`r${i}`} className="card-icon red" title="Cartão vermelho" />
      ))}
    </div>
  );
}

export function Scoreboard({ s, live = true }: { s: Snapshot; live?: boolean }) {
  const now = useNow(live && s.clock.running);
  return (
    <section className="scoreboard">
      <div className={`status-badge ${s.status}`}>{statusLabel[s.status]}</div>
      <div className="score-row">
        <div className="team home">
          <span className="team-name">{s.home_team}</span>
          <Cards yellow={s.cards.home_yellow} red={s.cards.home_red} />
        </div>
        <div className="score">
          {/* key = score: React remounts the span, which replays the bump animation */}
          <span key={`h${s.home_score}`} className="bump">{s.home_score}</span>
          <span className="sep">×</span>
          <span key={`a${s.away_score}`} className="bump">{s.away_score}</span>
        </div>
        <div className="team away">
          <span className="team-name">{s.away_team}</span>
          <Cards yellow={s.cards.away_yellow} red={s.cards.away_red} />
        </div>
      </div>
      <div className="clock">
        {s.status === "scheduled" ? `Início: ${formatKickoff(s.kickoff_at)}` : clockLabel(s, now)}
      </div>
    </section>
  );
}
