import { useMatchStream, type Connection } from "../lib/hooks";
import { HighlightOverlay } from "./HighlightOverlay";
import { Scoreboard } from "./Scoreboard";
import { Timeline } from "./Timeline";

const connectionLabel: Record<Connection, string> = {
  connecting: "Conectando…",
  open: "Conectado (tempo real)",
  reconnecting: "Reconectando…",
};

/** A match followed in real time over SSE. */
export function LiveMatch({ matchId, onShowStats }: { matchId: string; onShowStats: () => void }) {
  const { snapshot: s, connection, highlight } = useMatchStream(matchId);

  if (!s) return <p className="muted">{connectionLabel[connection]}</p>;
  return (
    <>
      <HighlightOverlay highlight={highlight} homeTeam={s.home_team} awayTeam={s.away_team} />
      <Scoreboard s={s} />
      <p className={`connection ${connection}`}>
        <span className="dot" /> {connectionLabel[connection]} · sequence {s.last_sequence}
      </p>
      {s.status === "finished" && (
        <button className="button" onClick={onShowStats}>
          Ver estatísticas
        </button>
      )}
      <h2>Lances</h2>
      <Timeline events={s.recent_events} homeTeam={s.home_team} awayTeam={s.away_team} />
    </>
  );
}
