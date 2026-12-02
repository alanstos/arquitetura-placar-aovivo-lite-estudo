import { describeEvent } from "../lib/format";
import type { MatchEvent } from "../lib/types";

/** Match events, newest first. Scheduling is not a match moment, so it is hidden. */
export function Timeline({
  events,
  homeTeam,
  awayTeam,
}: {
  events: MatchEvent[];
  homeTeam: string;
  awayTeam: string;
}) {
  const visible = events.filter((e) => e.type !== "MATCH_SCHEDULED").reverse();
  if (visible.length === 0) return <p className="muted">Nenhum lance ainda.</p>;
  return (
    <ol className="timeline">
      {visible.map((e) => {
        const { icon, text } = describeEvent(e, homeTeam, awayTeam);
        return (
          <li key={e.sequence} className={`tl-item ${e.team ?? "neutral"}`}>
            <span className="tl-minute">{e.minute}'</span>
            <span className="tl-icon">{icon}</span>
            <span className="tl-text">{text}</span>
          </li>
        );
      })}
    </ol>
  );
}
