// Package admin serves a small server-side page to create matches and events
// by hand (manual provider). It only uses HTML forms: no JavaScript, and every
// POST answers with a redirect back to the page (POST-Redirect-GET).
package admin

import (
	"bytes"
	"context"
	"embed"
	"fmt"
	"html/template"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/services/ingestion-api/internal/provider/manualprovider"
)

// Manual is what the page needs from the manual provider.
type Manual interface {
	Matches() []manualprovider.Match
	CreateMatch(ctx context.Context, home, away string, kickoffAt time.Time) (string, error)
	AddEvent(ctx context.Context, in manualprovider.EventInput) error
}

//go:embed page.html
var files embed.FS

// Handler serves /admin.
type Handler struct {
	manual Manual
	webURL string
	now    func() time.Time
	log    *slog.Logger
	page   *template.Template
}

// New builds the handler. webURL is where the frontend runs (linked from the page).
func New(manual Manual, webURL string, log *slog.Logger) *Handler {
	h := &Handler{manual: manual, webURL: webURL, now: time.Now, log: log}
	h.page = template.Must(template.New("page.html").Funcs(template.FuncMap{
		"eventLabel":  eventLabel,
		"statusLabel": statusLabel,
		"teamName":    teamName,
		"ago":         func(t time.Time) string { return ago(h.now().Sub(t)) },
	}).ParseFS(files, "page.html"))
	return h
}

// Register adds the admin routes to mux.
func (h *Handler) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /admin", h.show)
	mux.HandleFunc("POST /admin/matches", h.createMatch)
	mux.HandleFunc("POST /admin/matches/{id}/events", h.addEvent)
}

type matchView struct {
	manualprovider.Match
	Next events.EventType // next lifecycle step, "" when finished
	Live bool             // goals and cards allowed
}

type pageData struct {
	Error, Notice string
	WebURL        string
	Matches       []matchView
	Scoring       []events.EventType
}

func (h *Handler) show(w http.ResponseWriter, r *http.Request) {
	data := pageData{
		Error:   r.URL.Query().Get("err"),
		Notice:  r.URL.Query().Get("ok"),
		WebURL:  h.webURL,
		Scoring: []events.EventType{events.Goal, events.YellowCard, events.RedCard},
	}
	for _, m := range h.manual.Matches() {
		data.Matches = append(data.Matches, matchView{
			Match: m,
			Next:  manualprovider.NextLifecycle(m),
			Live:  m.Status == events.StatusLive,
		})
	}
	// Render into a buffer so a template error is a clean 500, not half a page.
	var buf bytes.Buffer
	if err := h.page.Execute(&buf, data); err != nil {
		h.log.Error("render admin page", "err", err)
		http.Error(w, "render error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	buf.WriteTo(w)
}

func (h *Handler) createMatch(w http.ResponseWriter, r *http.Request) {
	in := strings.TrimSpace(r.FormValue("kickoff_in"))
	var offset int
	if in != "" {
		n, err := strconv.Atoi(in)
		if err != nil {
			h.back(w, r, "", "", fmt.Errorf("início em minutos inválido: %q", in))
			return
		}
		offset = n
	}
	kickoff := h.now().Add(time.Duration(offset) * time.Minute)

	id, err := h.manual.CreateMatch(r.Context(), r.FormValue("home"), r.FormValue("away"), kickoff)
	h.back(w, r, id, "Jogo criado", err)
}

func (h *Handler) addEvent(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	in := manualprovider.EventInput{
		MatchID: id,
		Type:    events.EventType(r.FormValue("type")),
		Team:    events.Team(r.FormValue("team")),
		Player:  r.FormValue("player"),
	}
	if s := strings.TrimSpace(r.FormValue("minute")); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil {
			h.back(w, r, id, "", fmt.Errorf("minuto inválido: %q", s))
			return
		}
		in.Minute = &n
	}
	err := h.manual.AddEvent(r.Context(), in)
	h.back(w, r, id, eventLabel(in.Type)+" publicado", err)
}

// back redirects to the page with a notice or an error, anchored on the match.
func (h *Handler) back(w http.ResponseWriter, r *http.Request, matchID, notice string, err error) {
	q := url.Values{}
	if err != nil {
		h.log.Warn("admin command rejected", "match_id", matchID, "err", err)
		q.Set("err", err.Error())
	} else {
		q.Set("ok", notice)
	}
	target := "/admin?" + q.Encode()
	if matchID != "" {
		target += "#m-" + matchID
	}
	http.Redirect(w, r, target, http.StatusSeeOther)
}

func eventLabel(t events.EventType) string {
	switch t {
	case events.MatchScheduled:
		return "Agendado"
	case events.MatchStarted:
		return "Início do jogo"
	case events.Goal:
		return "Gol"
	case events.YellowCard:
		return "Cartão amarelo"
	case events.RedCard:
		return "Cartão vermelho"
	case events.HalfTime:
		return "Intervalo"
	case events.SecondHalfStarted:
		return "Início do 2º tempo"
	case events.MatchFinished:
		return "Fim de jogo"
	}
	return string(t)
}

func statusLabel(s events.MatchStatus) string {
	switch s {
	case events.StatusScheduled:
		return "agendado"
	case events.StatusLive:
		return "ao vivo"
	case events.StatusHalfTime:
		return "intervalo"
	case events.StatusFinished:
		return "encerrado"
	}
	return string(s)
}

func teamName(m manualprovider.Match, t events.Team) string {
	switch t {
	case events.Home:
		return m.HomeTeam
	case events.Away:
		return m.AwayTeam
	}
	return ""
}

// ago describes how long ago something happened ("há 3 min"), or how far in
// the future it is ("em 10 min") when d is negative.
func ago(d time.Duration) string {
	if d < 0 {
		return "em " + span(-d)
	}
	return "há " + span(d)
}

func span(d time.Duration) string {
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%d min", int(d.Minutes()))
	}
	return fmt.Sprintf("%dh%02d", int(d.Hours()), int(d.Minutes())%60)
}
