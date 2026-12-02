package events

import "testing"

func TestStatusAfter(t *testing.T) {
	cases := map[EventType]MatchStatus{
		MatchScheduled:    StatusScheduled,
		MatchStarted:      StatusLive,
		HalfTime:          StatusHalfTime,
		SecondHalfStarted: StatusLive,
		MatchFinished:     StatusFinished,
	}
	for typ, want := range cases {
		if got, ok := StatusAfter(typ); !ok || got != want {
			t.Errorf("StatusAfter(%s) = %q, %v; want %q", typ, got, ok, want)
		}
	}
	for _, typ := range []EventType{Goal, YellowCard, RedCard} {
		if _, ok := StatusAfter(typ); ok {
			t.Errorf("StatusAfter(%s) should not change the status", typ)
		}
	}
	if !StatusHalfTime.IsLive() || StatusFinished.IsLive() {
		t.Error("IsLive: half time is live, finished is not")
	}
}
