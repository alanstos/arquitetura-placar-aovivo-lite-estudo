import { MatchList } from "./components/MatchList";
import { MatchPage } from "./components/MatchPage";
import { useHashPath } from "./lib/hooks";

// Two screens, chosen by the URL hash (no router library needed):
//   #/                    match list
//   #/matches/{match_id}  one match (live or statistics)
export function App() {
  const path = useHashPath();
  const match = path.match(/^\/matches\/([0-9a-f-]{36})$/);

  return (
    <div className="app">
      <header className="app-header">
        <a href="#/">⚽ Placar ao vivo</a>
      </header>
      <main>{match ? <MatchPage key={match[1]} matchId={match[1]} /> : <MatchList />}</main>
    </div>
  );
}
