import { useEffect, useState } from "react";
import type { Highlight } from "../lib/hooks";

const DURATION_MS = 2500;

/** Full-screen animation for goals and cards. Each new highlight replays it. */
export function HighlightOverlay({
  highlight,
  homeTeam,
  awayTeam,
}: {
  highlight: Highlight | null;
  homeTeam: string;
  awayTeam: string;
}) {
  const [visible, setVisible] = useState<Highlight | null>(null);

  useEffect(() => {
    if (!highlight) return;
    setVisible(highlight);
    const t = setTimeout(() => setVisible(null), DURATION_MS);
    return () => clearTimeout(t);
  }, [highlight]);

  if (!visible) return null;
  const team = visible.team === "home" ? homeTeam : awayTeam;

  if (visible.type === "GOAL") {
    return (
      <div className="overlay" key={visible.key}>
        <div className="goal-banner">
          <span className="goal-ball">⚽</span>
          <strong>GOOOL!</strong>
          <span>{[visible.player, team].filter(Boolean).join(" · ")}</span>
        </div>
      </div>
    );
  }

  const color = visible.type === "YELLOW_CARD" ? "yellow" : "red";
  return (
    <div className="overlay" key={visible.key}>
      <div className="card-banner">
        <div className={`card-flip ${color}`} />
        <span>
          {color === "yellow" ? "Cartão amarelo" : "Cartão vermelho"}
          {visible.player ? ` · ${visible.player}` : ""} · {team}
        </span>
      </div>
    </div>
  );
}
