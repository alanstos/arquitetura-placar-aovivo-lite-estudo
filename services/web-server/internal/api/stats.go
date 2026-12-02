package api

import (
	"net/http"
	"sort"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
)

// Stats is the response of GET /matches/{match_id}/stats. It is computed from
// the Postgres event log, so it is meant for finished matches (no live updates).
type Stats struct {
	MatchID   string             `json:"match_id"`
	HomeTeam  string             `json:"home_team"`
	AwayTeam  string             `json:"away_team"`
	Status    events.MatchStatus `json:"status"`
	HomeScore int                `json:"home_score"`
	AwayScore int                `json:"away_score"`
	Home      TeamStats          `json:"home"`
	Away      TeamStats          `json:"away"`
	Timeline  []events.Event     `json:"timeline"` // every event, in sequence order
}

// TeamStats counts what one team did.
type TeamStats struct {
	Goals           int      `json:"goals"`
	FirstHalfGoals  int      `json:"first_half_goals"`
	SecondHalfGoals int      `json:"second_half_goals"`
	YellowCards     int      `json:"yellow_cards"`
	RedCards        int      `json:"red_cards"`
	Scorers         []Scorer `json:"scorers"`
}

// Scorer is a player and the minutes of their goals.
type Scorer struct {
	Player  string `json:"player"`
	Goals   int    `json:"goals"`
	Minutes []int  `json:"minutes"`
}

// GET /matches/{match_id}/stats
func (s *Server) matchStats(w http.ResponseWriter, r *http.Request) {
	id, ok := matchID(w, r)
	if !ok {
		return
	}
	list, err := s.history.MatchEvents(r.Context(), id)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	if len(list) == 0 {
		writeError(w, http.StatusNotFound, errNotFound.Error())
		return
	}
	writeJSON(w, http.StatusOK, computeStats(list))
}

// computeStats derives the statistics from the events of one match.
func computeStats(list []events.Event) Stats {
	snap := rebuild(list) // teams, score and status, exactly as the live view
	st := Stats{
		MatchID: snap.MatchID, HomeTeam: snap.HomeTeam, AwayTeam: snap.AwayTeam,
		Status: snap.Status, HomeScore: snap.HomeScore, AwayScore: snap.AwayScore,
		Timeline: list,
	}

	secondHalf := false
	scorers := map[events.Team]map[string]*Scorer{events.Home: {}, events.Away: {}}
	for _, e := range list {
		team := &st.Home
		if e.Team == events.Away {
			team = &st.Away
		}
		switch e.Type {
		case events.SecondHalfStarted:
			secondHalf = true
		case events.Goal:
			team.Goals++
			if secondHalf {
				team.SecondHalfGoals++
			} else {
				team.FirstHalfGoals++
			}
			if e.Player != "" {
				sc := scorers[e.Team][e.Player]
				if sc == nil {
					sc = &Scorer{Player: e.Player}
					scorers[e.Team][e.Player] = sc
				}
				sc.Goals++
				sc.Minutes = append(sc.Minutes, e.Minute)
			}
		case events.YellowCard:
			team.YellowCards++
		case events.RedCard:
			team.RedCards++
		}
	}
	st.Home.Scorers = sortedScorers(scorers[events.Home])
	st.Away.Scorers = sortedScorers(scorers[events.Away])
	return st
}

// sortedScorers orders by goals (desc), then by first goal minute.
func sortedScorers(m map[string]*Scorer) []Scorer {
	out := make([]Scorer, 0, len(m))
	for _, sc := range m {
		out = append(out, *sc)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Goals != out[j].Goals {
			return out[i].Goals > out[j].Goals
		}
		return out[i].Minutes[0] < out[j].Minutes[0]
	})
	return out
}
