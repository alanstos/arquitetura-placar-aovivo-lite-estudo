import { formatKickoff, isLive, statusLabel } from "../lib/format";
import { useMatches } from "../lib/hooks";
import type { MatchSummary } from "../lib/types";

function MatchRow({ m }: { m: MatchSummary }) {
  return (
    <li>
      <a className={`match-row ${m.status}`} href={`#/matches/${m.match_id}`}>
        <span className={`status-badge ${m.status}`}>{statusLabel[m.status]}</span>
        <span className="row-team home">{m.home_team}</span>
        <span className="row-score">
          {m.status === "scheduled" ? "×" : `${m.home_score} × ${m.away_score}`}
        </span>
        <span className="row-team away">{m.away_team}</span>
        <span className="row-when">{formatKickoff(m.kickoff_at)}</span>
      </a>
    </li>
  );
}

function Section({ title, matches, empty }: { title: string; matches: MatchSummary[]; empty: string }) {
  return (
    <section className="list-section">
      <h2>{title}</h2>
      {matches.length === 0 ? (
        <p className="muted">{empty}</p>
      ) : (
        <ul className="match-list">
          {matches.map((m) => (
            <MatchRow key={m.match_id} m={m} />
          ))}
        </ul>
      )}
    </section>
  );
}

export function MatchList() {
  const { matches, error } = useMatches();
  if (error) return <p className="error">Erro ao carregar partidas: {error}</p>;
  if (!matches) return <p className="muted">Carregando…</p>;

  const byKickoff = (a: MatchSummary, b: MatchSummary) => a.kickoff_at.localeCompare(b.kickoff_at);
  const live = matches.filter((m) => isLive(m.status));
  const scheduled = matches.filter((m) => m.status === "scheduled").sort(byKickoff);
  const finished = matches.filter((m) => m.status === "finished"); // newest first (API order)

  return (
    <>
      <Section title="Ao vivo" matches={live} empty="Nenhuma partida em andamento." />
      <Section title="Próximas" matches={scheduled} empty="Nenhuma partida agendada." />
      <Section title="Encerradas" matches={finished} empty="Nenhuma partida encerrada." />
    </>
  );
}
