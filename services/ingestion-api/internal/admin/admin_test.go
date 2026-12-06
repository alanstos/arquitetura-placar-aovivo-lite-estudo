package admin

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/provider/manualprovider"
)

type fakeManual struct {
	matches []manualprovider.Match
	created []string // "home x away @ kickoff"
	added   []manualprovider.EventInput
	err     error
}

func (f *fakeManual) Matches() []manualprovider.Match { return f.matches }

func (f *fakeManual) CreateMatch(_ context.Context, home, away string, kickoffAt time.Time) (string, error) {
	if f.err != nil {
		return "", f.err
	}
	f.created = append(f.created, home+" x "+away+" @ "+kickoffAt.Format(time.TimeOnly))
	return "new-id", nil
}

func (f *fakeManual) AddEvent(_ context.Context, in manualprovider.EventInput) error {
	if f.err != nil {
		return f.err
	}
	f.added = append(f.added, in)
	return nil
}

var now = time.Date(2026, 12, 5, 20, 0, 0, 0, time.UTC)

func newServer(f *fakeManual) *http.ServeMux {
	h := New(f, "http://localhost:3000", slog.New(slog.NewTextHandler(io.Discard, nil)))
	h.now = func() time.Time { return now }
	mux := http.NewServeMux()
	h.Register(mux)
	return mux
}

func post(mux http.Handler, path string, form url.Values) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec
}

func TestPageShowsMatchesAndNextStep(t *testing.T) {
	live := manualprovider.Match{
		MatchID: "abc", HomeTeam: "Aurora FC", AwayTeam: "Serra Azul",
		Status: events.StatusLive, Period: 1, HomeScore: 1, KickoffAt: now.Add(-10 * time.Minute),
		Events: []manualprovider.Entry{
			{Type: events.MatchScheduled, OccurredAt: now.Add(-11 * time.Minute)},
			{Type: events.Goal, Minute: 7, Team: events.Home, Player: "Ana", OccurredAt: now.Add(-3 * time.Minute)},
		},
	}
	mux := newServer(&fakeManual{matches: []manualprovider.Match{live}})

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin?err=boom", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()

	for _, want := range []string{
		"Aurora FC 1 × 0 Serra Azul", "ao vivo", "1º tempo", `id="m-abc"`,
		`value="HALF_TIME"`, ">Intervalo<", // next lifecycle step
		`<option value="GOAL">Gol</option>`, // live: goals and cards allowed
		"7' · Gol · Aurora FC (Ana)", "há 3 min", "kickoff há 10 min",
		`class="flash err">boom`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("page does not contain %q", want)
		}
	}
}

func TestCreateMatchRedirectsBackToTheMatch(t *testing.T) {
	f := &fakeManual{}
	rec := post(newServer(f), "/admin/matches", url.Values{
		"home": {"A"}, "away": {"B"}, "kickoff_in": {"15"},
	})
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("status = %d, want 303", rec.Code)
	}
	if loc := rec.Header().Get("Location"); !strings.HasPrefix(loc, "/admin?ok=") || !strings.HasSuffix(loc, "#m-new-id") {
		t.Errorf("Location = %q", loc)
	}
	if len(f.created) != 1 || f.created[0] != "A x B @ 20:15:00" {
		t.Errorf("created = %v, want kickoff 15 min from now", f.created)
	}
}

func TestAddEventParsesForm(t *testing.T) {
	f := &fakeManual{}
	post(newServer(f), "/admin/matches/abc/events", url.Values{
		"type": {"GOAL"}, "team": {"away"}, "player": {"Bia"}, "minute": {"12"},
	})
	post(newServer(f), "/admin/matches/abc/events", url.Values{"type": {"HALF_TIME"}})

	if len(f.added) != 2 {
		t.Fatalf("added %d events, want 2", len(f.added))
	}
	g := f.added[0]
	if g.MatchID != "abc" || g.Type != events.Goal || g.Team != events.Away || g.Player != "Bia" || g.Minute == nil || *g.Minute != 12 {
		t.Errorf("goal input = %+v", g)
	}
	if f.added[1].Minute != nil {
		t.Error("an empty minute must mean automatic (nil)")
	}
}

func TestErrorsGoBackToThePage(t *testing.T) {
	f := &fakeManual{err: errors.New("GOAL is only allowed while the match is live")}
	for _, tc := range []struct {
		path string
		form url.Values
	}{
		{"/admin/matches/abc/events", url.Values{"type": {"GOAL"}, "team": {"home"}}},
		{"/admin/matches/abc/events", url.Values{"type": {"GOAL"}, "minute": {"dez"}}},
		{"/admin/matches", url.Values{"home": {"A"}, "away": {"B"}, "kickoff_in": {"x"}}},
	} {
		rec := post(newServer(f), tc.path, tc.form)
		loc, _ := url.Parse(rec.Header().Get("Location"))
		if rec.Code != http.StatusSeeOther || loc.Query().Get("err") == "" {
			t.Errorf("%s %v: status %d, Location %q; want redirect with err", tc.path, tc.form, rec.Code, loc)
		}
	}
}
