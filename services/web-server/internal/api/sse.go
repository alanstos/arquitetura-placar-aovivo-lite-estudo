package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/events"
	"github.com/alanstos/arquitetura-placar-aovivo-lite-estudo/pkg/livestate"
)

// SSE event names sent to the browser.
const (
	sseSnapshot   = "snapshot"    // data = MatchDetail; id = its last_sequence
	sseMatchEvent = "match_event" // data = canonical event; id = its sequence
)

// GET /matches/{match_id}/events (Server-Sent Events)
//
// Protocol:
//  1. subscribe to the match channel BEFORE reading the snapshot, so an event
//     published in between is not lost (at worst it arrives twice);
//  2. send the snapshot, or only the missed events when the browser reconnects
//     with Last-Event-ID and the snapshot still has them;
//  3. forward live events with sequence > last sent. Older ones are dropped
//     (duplicates). A jump in sequence means Pub/Sub lost a message: send a
//     fresh snapshot so the browser catches up.
func (s *Server) matchStream(w http.ResponseWriter, r *http.Request) {
	id, ok := matchID(w, r)
	if !ok {
		return
	}
	ctx := r.Context()

	msgs, stop, err := s.live.Subscribe(ctx, livestate.MatchChannel(id))
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	defer stop()

	detail, err := s.detail(ctx, id)
	if errors.Is(err, errNotFound) {
		writeError(w, http.StatusNotFound, err.Error())
		return
	}
	if err != nil {
		s.internalError(w, r, err)
		return
	}

	out, err := startSSE(w)
	if err != nil {
		return // headers are already sent; the client went away
	}
	lastSent, err := resume(out, detail, lastEventID(r))
	if err != nil {
		return // client went away
	}

	heartbeat := time.NewTicker(s.Heartbeat)
	defer heartbeat.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-heartbeat.C:
			if out.comment("ping") != nil {
				return
			}
		case raw, open := <-msgs:
			if !open {
				return
			}
			e, err := events.Unmarshal(raw)
			if err != nil {
				s.log.Warn("invalid event on pub/sub", "match_id", id, "err", err)
				continue
			}
			if e.Sequence <= lastSent {
				continue // already sent (in the snapshot or before)
			}
			if e.Sequence > lastSent+1 {
				s.log.Warn("sequence gap on stream, resending snapshot",
					"match_id", id, "last_sent", lastSent, "received", e.Sequence)
				detail, err := s.detail(ctx, id)
				if err != nil {
					s.log.Error("reload snapshot", "match_id", id, "err", err)
					return // the browser reconnects and starts over
				}
				if out.send(sseSnapshot, detail.LastSequence, detail) != nil {
					return
				}
				lastSent = detail.LastSequence
				if e.Sequence <= lastSent {
					continue
				}
				// The snapshot may still lag behind Pub/Sub (they are written
				// by different consumers). Send the event anyway: the browser
				// sees the gap and reloads the snapshot later.
			}
			if out.send(sseMatchEvent, e.Sequence, e) != nil {
				return
			}
			lastSent = e.Sequence
		}
	}
}

// resume sends what a (re)connecting browser needs and returns the last
// sequence it now has.
func resume(out *sseWriter, detail MatchDetail, lastID int64) (int64, error) {
	snap := detail.Snapshot
	if lastID > 0 && lastID <= snap.LastSequence {
		var missed []events.Event
		for _, e := range snap.RecentEvents {
			if e.Sequence > lastID {
				missed = append(missed, e)
			}
		}
		// The recent events cover the gap only if nothing is missing between
		// what the browser has and the first event we would send.
		if lastID == snap.LastSequence || (len(missed) > 0 && missed[0].Sequence == lastID+1) {
			for _, e := range missed {
				if err := out.send(sseMatchEvent, e.Sequence, e); err != nil {
					return 0, err
				}
			}
			return snap.LastSequence, nil
		}
	}
	return snap.LastSequence, out.send(sseSnapshot, snap.LastSequence, detail)
}

// lastEventID reads the sequence the browser already has. EventSource sends
// the Last-Event-ID header when it reconnects by itself; the query parameter
// is for clients that reconnect by hand.
func lastEventID(r *http.Request) int64 {
	v := r.Header.Get("Last-Event-ID")
	if v == "" {
		v = r.URL.Query().Get("last_event_id")
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// GET /events (Server-Sent Events)
//
// Every event of every match, for the match list. No snapshot and no ids:
// the list reloads GET /matches when it (re)connects and on each event it
// cannot apply by itself.
func (s *Server) allMatchesStream(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	msgs, stop, err := s.live.Subscribe(ctx, livestate.AllMatchesChannel)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	defer stop()

	out, err := startSSE(w)
	if err != nil {
		return // headers are already sent; the client went away
	}
	heartbeat := time.NewTicker(s.Heartbeat)
	defer heartbeat.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-heartbeat.C:
			if out.comment("ping") != nil {
				return
			}
		case raw, open := <-msgs:
			if !open {
				return
			}
			e, err := events.Unmarshal(raw)
			if err != nil {
				s.log.Warn("invalid event on pub/sub", "err", err)
				continue
			}
			if out.send(sseMatchEvent, 0, e) != nil {
				return
			}
		}
	}
}

// sseWriter writes the text/event-stream format and flushes every message.
type sseWriter struct {
	w  http.ResponseWriter
	rc *http.ResponseController
}

func startSSE(w http.ResponseWriter) (*sseWriter, error) {
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no") // tell proxies (nginx) not to buffer
	w.WriteHeader(http.StatusOK)

	out := &sseWriter{w: w, rc: http.NewResponseController(w)}
	// retry: how long the browser waits before reconnecting (ms).
	if _, err := fmt.Fprint(w, "retry: 3000\n\n"); err != nil {
		return nil, err
	}
	return out, out.rc.Flush()
}

// send writes one message. id 0 means "no id" (the browser keeps the last one).
func (o *sseWriter) send(event string, id int64, v any) error {
	data, err := json.Marshal(v) // single line: JSON has no raw newlines
	if err != nil {
		return err
	}
	if id > 0 {
		_, err = fmt.Fprintf(o.w, "event: %s\nid: %d\ndata: %s\n\n", event, id, data)
	} else {
		_, err = fmt.Fprintf(o.w, "event: %s\ndata: %s\n\n", event, data)
	}
	if err != nil {
		return err
	}
	return o.rc.Flush()
}

// comment writes a line the browser ignores (used as heartbeat).
func (o *sseWriter) comment(text string) error {
	if _, err := fmt.Fprintf(o.w, ": %s\n\n", text); err != nil {
		return err
	}
	return o.rc.Flush()
}
