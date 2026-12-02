import { useEffect, useState } from "react";
import { getStats } from "../lib/api";
import type { Snapshot, Stats, TeamStats } from "../lib/types";
import { Scoreboard } from "./Scoreboard";
import { Timeline } from "./Timeline";

function StatRow({ label, home, away }: { label: string; home: number; away: number }) {
  const total = home + away || 1;
  return (
    <div className="stat-row">
      <span className="stat-value">{home}</span>
      <div className="stat-middle">
        <span className="stat-label">{label}</span>
        <div className="stat-bar">
          <div className="stat-home" style={{ width: `${(home / total) * 100}%` }} />
          <div className="stat-away" style={{ width: `${(away / total) * 100}%` }} />
        </div>
      </div>
      <span className="stat-value">{away}</span>
    </div>
  );
}

function Scorers({ team }: { team: TeamStats }) {
  if (team.scorers.length === 0) return <p className="muted">—</p>;
  return (
    <ul className="scorers">
      {team.scorers.map((sc) => (
        <li key={sc.player}>
          ⚽ {sc.player} <span className="muted">{sc.minutes.map((m) => `${m}'`).join(", ")}</span>
        </li>
      ))}
    </ul>
  );
}

/** Statistics of a past match (from Postgres, no real time). */
export function FinishedMatch({ matchId, snapshot }: { matchId: string; snapshot: Snapshot }) {
  const [stats, setStats] = useState<Stats | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    getStats(matchId).then(setStats, (err) => setError(String(err)));
  }, [matchId]);

  return (
    <>
      <Scoreboard s={snapshot} live={false} />
      {error && <p className="error">Erro ao carregar estatísticas: {error}</p>}
      {!stats && !error && <p className="muted">Carregando estatísticas…</p>}
      {stats && (
        <>
          <h2>Estatísticas</h2>
          <div className="stats">
            <StatRow label="Gols" home={stats.home.goals} away={stats.away.goals} />
            <StatRow label="Gols no 1º tempo" home={stats.home.first_half_goals} away={stats.away.first_half_goals} />
            <StatRow label="Gols no 2º tempo" home={stats.home.second_half_goals} away={stats.away.second_half_goals} />
            <StatRow label="Cartões amarelos" home={stats.home.yellow_cards} away={stats.away.yellow_cards} />
            <StatRow label="Cartões vermelhos" home={stats.home.red_cards} away={stats.away.red_cards} />
          </div>
          <h2>Artilheiros</h2>
          <div className="scorers-grid">
            <div>
              <h3>{stats.home_team}</h3>
              <Scorers team={stats.home} />
            </div>
            <div>
              <h3>{stats.away_team}</h3>
              <Scorers team={stats.away} />
            </div>
          </div>
          <h2>Lances</h2>
          <Timeline events={stats.timeline} homeTeam={stats.home_team} awayTeam={stats.away_team} />
        </>
      )}
    </>
  );
}
