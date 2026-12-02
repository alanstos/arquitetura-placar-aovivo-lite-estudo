package events

// MatchStatus is the lifecycle state of a match, derived from its events.
// The same values are used by the Postgres projection and the Redis snapshot.
type MatchStatus string

const (
	StatusScheduled MatchStatus = "scheduled"
	StatusLive      MatchStatus = "live"
	StatusHalfTime  MatchStatus = "half_time"
	StatusFinished  MatchStatus = "finished"
)

// StatusAfter returns the match status an event of type t leads to.
// ok is false for events that do not change the status (goals, cards).
func StatusAfter(t EventType) (status MatchStatus, ok bool) {
	switch t {
	case MatchScheduled:
		return StatusScheduled, true
	case MatchStarted, SecondHalfStarted:
		return StatusLive, true
	case HalfTime:
		return StatusHalfTime, true
	case MatchFinished:
		return StatusFinished, true
	}
	return "", false
}

// IsLive reports whether the match is in progress (including half time).
func (s MatchStatus) IsLive() bool {
	return s == StatusLive || s == StatusHalfTime
}
