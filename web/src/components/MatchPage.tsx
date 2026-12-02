import { useEffect, useState } from "react";
import { getMatch } from "../lib/api";
import type { Snapshot } from "../lib/types";
import { FinishedMatch } from "./FinishedMatch";
import { LiveMatch } from "./LiveMatch";

/**
 * Decides how to show a match: finished → statistics (Postgres, static);
 * otherwise → real time (SSE). A live match that ends offers the statistics.
 */
export function MatchPage({ matchId }: { matchId: string }) {
  const [detail, setDetail] = useState<Snapshot | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [showStats, setShowStats] = useState(false);

  useEffect(() => {
    setDetail(null);
    setError(null);
    setShowStats(false);
    getMatch(matchId).then(setDetail, (err) => setError(String(err)));
  }, [matchId]);

  // Reload the detail when switching to statistics so the scoreboard is final.
  const openStats = () => {
    getMatch(matchId).then((d) => {
      setDetail(d);
      setShowStats(true);
    }, (err) => setError(String(err)));
  };

  return (
    <>
      <a className="back" href="#/">
        ← Partidas
      </a>
      {error && <p className="error">{error}</p>}
      {!detail && !error && <p className="muted">Carregando…</p>}
      {detail &&
        (detail.status === "finished" || showStats ? (
          <FinishedMatch matchId={matchId} snapshot={detail} />
        ) : (
          <LiveMatch matchId={matchId} onShowStats={openStats} />
        ))}
    </>
  );
}
