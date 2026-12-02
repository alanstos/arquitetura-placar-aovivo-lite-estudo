package api

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/livestate"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/web-server/internal/postgres"
)

var (
	liveID     = events.MatchID("csv", "1001")
	finishedID = events.MatchID("csv", "1002")
	kickoff    = time.Date(2026, 12, 2, 20, 0, 0, 0, time.UTC)
)

// matchEvents builds the first n events of a match:
// scheduled, started, goal home (Ana 10'), yellow away, half time,
// second half, goal home (Ana 60'), goal away (Bia 70'), red away, finished.
func matchEvents(t *testing.T, id string, n int) []events.Event {
	t.Helper()
	ev := func(seq int64, typ events.EventType, minute int, team events.Team, player string) events.Event {
		e := events.New(id, seq, typ, minute, kickoff.Add(time.Duration(minute)*time.Minute))
		e.Team, e.Player = team, player
		return e
	}
	sched, err := ev(1, events.MatchScheduled, 0, "", "").
		WithPayload(events.ScheduledPayload{HomeTeam: "Home FC", AwayTeam: "Away FC", KickoffAt: kickoff})
	if err != nil {
		t.Fatal(err)
	}
	all := []events.Event{
		sched,
		ev(2, events.MatchStarted, 0, "", ""),
		ev(3, events.Goal, 10, events.Home, "Ana"),
		ev(4, events.YellowCard, 20, events.Away, "Caio"),
		ev(5, events.HalfTime, 45, "", ""),
		ev(6, events.SecondHalfStarted, 46, "", ""),
		ev(7, events.Goal, 60, events.Home, "Ana"),
		ev(8, events.Goal, 70, events.Away, "Bia"),
		ev(9, events.RedCard, 80, events.Away, "Caio"),
		ev(10, events.MatchFinished, 90, "", ""),
	}
	return all[:n]
}

// fakeHistory is Postgres: the finished match is stored.
type fakeHistory struct{ events map[string][]events.Event }

func (f *fakeHistory) ListMatches(context.Context, events.MatchStatus) ([]postgres.MatchSummary, error) {
	return []postgres.MatchSummary{{MatchID: finishedID, Status: events.StatusFinished}}, nil
}

func (f *fakeHistory) MatchEvents(_ context.Context, id string) ([]events.Event, error) {
	return f.events[id], nil
}

// fakeLive is Redis: snapshots plus one Pub/Sub channel fed by the test.
type fakeLive struct {
	snaps map[string]*livestate.Snapshot
	pub   chan []byte
}

func (f *fakeLive) Snapshot(_ context.Context, id string) (*livestate.Snapshot, error) {
	if s, ok := f.snaps[id]; ok {
		cp := *s
		return &cp, nil
	}
	return nil, nil
}

func (f *fakeLive) Subscribe(context.Context, string) (<-chan []byte, func(), error) {
	return f.pub, func() {}, nil
}

func snapshotOf(list []events.Event) *livestate.Snapshot {
	s := rebuild(list)
	return &s
}

func newTestServer(t *testing.T, liveEvents int) (*httptest.Server, *fakeLive) {
	t.Helper()
	live := &fakeLive{
		snaps: map[string]*livestate.Snapshot{liveID: snapshotOf(matchEvents(t, liveID, liveEvents))},
		pub:   make(chan []byte, 16),
	}
	history := &fakeHistory{events: map[string][]events.Event{
		finishedID: matchEvents(t, finishedID, 10),
		liveID:     matchEvents(t, liveID, liveEvents),
	}}
	s := New(history, live, slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv := httptest.NewServer(s.Handler())
	t.Cleanup(srv.Close)
	return srv, live
}

func getJSON(t *testing.T, url string, wantStatus int, v any) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != wantStatus {
		t.Fatalf("GET %s = %d, want %d", url, resp.StatusCode, wantStatus)
	}
	if v != nil {
		if err := json.NewDecoder(resp.Body).Decode(v); err != nil {
			t.Fatal(err)
		}
	}
}

func TestGetMatchPicksTheSource(t *testing.T) {
	srv, _ := newTestServer(t, 4)

	var live MatchDetail
	getJSON(t, srv.URL+"/matches/"+liveID, http.StatusOK, &live)
	if live.Source != "redis" || live.Status != events.StatusLive || live.HomeScore != 1 {
		t.Fatalf("live match: %+v", live)
	}

	var finished MatchDetail
	getJSON(t, srv.URL+"/matches/"+finishedID, http.StatusOK, &finished)
	if finished.Source != "postgres" || finished.Status != events.StatusFinished ||
		finished.HomeScore != 2 || finished.AwayScore != 1 {
		t.Fatalf("finished match: %+v", finished)
	}

	getJSON(t, srv.URL+"/matches/1001", http.StatusBadRequest, nil)
	getJSON(t, srv.URL+"/matches/"+events.MatchID("csv", "9999"), http.StatusNotFound, nil)
	getJSON(t, srv.URL+"/matches?status=bogus", http.StatusBadRequest, nil)
}

func TestStats(t *testing.T) {
	srv, _ := newTestServer(t, 4)
	var st Stats
	getJSON(t, srv.URL+"/matches/"+finishedID+"/stats", http.StatusOK, &st)

	if st.HomeTeam != "Home FC" || st.HomeScore != 2 || st.AwayScore != 1 || len(st.Timeline) != 10 {
		t.Fatalf("stats header: %+v", st)
	}
	if st.Home.FirstHalfGoals != 1 || st.Home.SecondHalfGoals != 1 || st.Away.SecondHalfGoals != 1 {
		t.Fatalf("goals per half: home %+v away %+v", st.Home, st.Away)
	}
	if st.Away.YellowCards != 1 || st.Away.RedCards != 1 || st.Home.YellowCards != 0 {
		t.Fatalf("cards: home %+v away %+v", st.Home, st.Away)
	}
	if len(st.Home.Scorers) != 1 || st.Home.Scorers[0].Player != "Ana" || st.Home.Scorers[0].Goals != 2 ||
		st.Home.Scorers[0].Minutes[1] != 60 {
		t.Fatalf("home scorers: %+v", st.Home.Scorers)
	}
}

// frame is one SSE message.
type frame struct {
	event string
	id    int64
	data  string
}

// sseClient opens a stream and reads frames from it.
type sseClient struct {
	t    *testing.T
	body io.Closer
	r    *bufio.Reader
}

func openStream(t *testing.T, url, lastEventID string) *sseClient {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, url, nil)
	if lastEventID != "" {
		req.Header.Set("Last-Event-ID", lastEventID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type = %q", ct)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return &sseClient{t: t, body: resp.Body, r: bufio.NewReader(resp.Body)}
}

func (c *sseClient) next() frame {
	c.t.Helper()
	var f frame
	for {
		line, err := c.r.ReadString('\n')
		if err != nil {
			c.t.Fatalf("read stream: %v", err)
		}
		line = strings.TrimRight(line, "\n")
		switch {
		case line == "":
			if f.event != "" {
				return f
			}
		case strings.HasPrefix(line, "event: "):
			f.event = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "id: "):
			f.id, _ = strconv.ParseInt(strings.TrimPrefix(line, "id: "), 10, 64)
		case strings.HasPrefix(line, "data: "):
			f.data = strings.TrimPrefix(line, "data: ")
		}
		// "retry:" and ": comment" lines are ignored.
	}
}

func publish(t *testing.T, live *fakeLive, e events.Event) {
	t.Helper()
	b, err := events.Marshal(e)
	if err != nil {
		t.Fatal(err)
	}
	live.pub <- b
}

func TestStreamSendsSnapshotThenNewEventsOnly(t *testing.T) {
	srv, live := newTestServer(t, 4)
	all := matchEvents(t, liveID, 10)
	c := openStream(t, srv.URL+"/matches/"+liveID+"/events", "")

	f := c.next()
	if f.event != sseSnapshot || f.id != 4 {
		t.Fatalf("first frame = %+v, want snapshot with id 4", f)
	}

	// Seq 3 and 4 are already in the snapshot (subscribed before reading it): dropped.
	publish(t, live, all[2])
	publish(t, live, all[3])
	publish(t, live, all[4]) // seq 5
	publish(t, live, all[4]) // duplicate
	publish(t, live, all[5]) // seq 6

	for _, want := range []int64{5, 6} {
		f := c.next()
		if f.event != sseMatchEvent || f.id != want {
			t.Fatalf("frame = %+v, want match_event %d", f, want)
		}
	}
}

func TestStreamResumesFromLastEventID(t *testing.T) {
	srv, _ := newTestServer(t, 6)

	// The browser had sequence 3: it gets only 4, 5 and 6, no snapshot.
	c := openStream(t, srv.URL+"/matches/"+liveID+"/events", "3")
	for _, want := range []int64{4, 5, 6} {
		f := c.next()
		if f.event != sseMatchEvent || f.id != want {
			t.Fatalf("frame = %+v, want match_event %d", f, want)
		}
	}

	// A Last-Event-ID ahead of the snapshot (e.g. Redis was reset) gets a snapshot.
	c2 := openStream(t, srv.URL+"/matches/"+liveID+"/events", "99")
	if f := c2.next(); f.event != sseSnapshot || f.id != 6 {
		t.Fatalf("frame = %+v, want snapshot 6", f)
	}
}

func TestStreamResendsSnapshotOnGap(t *testing.T) {
	srv, live := newTestServer(t, 4)
	all := matchEvents(t, liveID, 10)
	c := openStream(t, srv.URL+"/matches/"+liveID+"/events", "")
	c.next() // snapshot 4

	// Pub/Sub lost seq 5 and 6; meanwhile Redis state applied them.
	live.snaps[liveID] = snapshotOf(all[:7])
	publish(t, live, all[6]) // seq 7 is already in the new snapshot

	if f := c.next(); f.event != sseSnapshot || f.id != 7 {
		t.Fatalf("frame = %+v, want snapshot 7", f)
	}
	publish(t, live, all[7]) // seq 8
	if f := c.next(); f.event != sseMatchEvent || f.id != 8 {
		t.Fatalf("frame = %+v, want match_event 8", f)
	}
}
