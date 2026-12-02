import { useEffect, useRef, useState } from "react";
import { allEventsURL, getMatch, listMatches, matchStreamURL } from "./api";
import { applyEvent } from "./matchState";
import type { MatchEvent, MatchSummary, Snapshot, Team } from "./types";

export type Connection = "connecting" | "open" | "reconnecting";

const RETRY_MS = 3000;

/**
 * An EventSource that never gives up.
 *
 * The browser reconnects by itself after a network error (sending
 * Last-Event-ID), but per the SSE spec it stops for good when a reconnection
 * gets a non-200 answer, e.g. a 502 from the proxy while the WebServer
 * restarts. In that case we open a new EventSource after RETRY_MS, with a URL
 * built at that moment (so it can carry ?last_event_id=).
 */
function persistentEventSource(
  makeURL: () => string,
  listeners: Record<string, (m: MessageEvent) => void>,
  onState: (c: Connection) => void,
): () => void {
  let es: EventSource;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let stopped = false;

  const connect = () => {
    es = new EventSource(makeURL());
    es.onopen = () => onState("open");
    es.onerror = () => {
      onState("reconnecting");
      if (es.readyState === EventSource.CLOSED) {
        timer = setTimeout(() => !stopped && connect(), RETRY_MS);
      }
    };
    for (const [name, fn] of Object.entries(listeners)) {
      es.addEventListener(name, fn as EventListener);
    }
  };

  connect();
  return () => {
    stopped = true;
    clearTimeout(timer);
    es.close();
  };
}

/** An event worth an animation (goal or card), keyed by sequence. */
export interface Highlight {
  key: number;
  type: "GOAL" | "YELLOW_CARD" | "RED_CARD";
  team?: Team;
  player?: string;
}

/**
 * Follows a match over SSE.
 *
 * - "snapshot" replaces the state (first message, or after a server-side gap).
 * - "match_event" is applied only if sequence = last + 1. Duplicates are
 *   ignored; a gap triggers a reload of GET /matches/{id}.
 * - EventSource reconnects by itself and sends Last-Event-ID, so the server
 *   resends only what we missed.
 */
export function useMatchStream(matchId: string) {
  const [snapshot, setSnapshot] = useState<Snapshot | null>(null);
  const [connection, setConnection] = useState<Connection>("connecting");
  const [highlight, setHighlight] = useState<Highlight | null>(null);
  // The latest snapshot, readable from event handlers without re-subscribing.
  const current = useRef<Snapshot | null>(null);

  useEffect(() => {
    let disposed = false;
    let reloading = false;
    current.current = null;
    setSnapshot(null);
    setConnection("connecting");

    const replace = (s: Snapshot) => {
      current.current = s;
      setSnapshot(s);
    };

    const reload = async () => {
      if (reloading) return;
      reloading = true;
      try {
        const s = await getMatch(matchId);
        const have = current.current?.last_sequence ?? 0;
        if (!disposed && s.last_sequence >= have) replace(s);
      } catch (err) {
        console.warn("reload snapshot failed", err);
      } finally {
        reloading = false;
      }
    };

    const onSnapshot = (m: MessageEvent) => {
      replace(JSON.parse(m.data));
      setConnection("open");
    };

    const onMatchEvent = (m: MessageEvent) => {
      const e: MatchEvent = JSON.parse(m.data);
      const s = current.current;
      if (!s) return; // the snapshot always comes first
      const result = applyEvent(s, e);
      switch (result.kind) {
        case "applied":
          replace(result.snapshot);
          if (e.type === "GOAL" || e.type === "YELLOW_CARD" || e.type === "RED_CARD") {
            setHighlight({ key: e.sequence, type: e.type, team: e.team, player: e.player });
          }
          break;
        case "gap":
          console.warn(`sequence gap: expected ${result.expected}, got ${result.received}; reloading`);
          reload();
          break;
        case "duplicate":
          break;
      }
    };

    // On a manual reconnection, tell the server what we already have.
    const url = () => {
      const last = current.current?.last_sequence;
      return matchStreamURL(matchId) + (last ? `?last_event_id=${last}` : "");
    };
    const close = persistentEventSource(
      url,
      { snapshot: onSnapshot, match_event: onMatchEvent },
      setConnection,
    );

    return () => {
      disposed = true;
      close();
    };
  }, [matchId]);

  return { snapshot, connection, highlight };
}

/**
 * The match list: loaded from GET /matches and reloaded whenever any match
 * changes (GET /events). Reloads are grouped so a burst of events (e.g. the
 * history being replayed) costs one request.
 */
export function useMatches() {
  const [matches, setMatches] = useState<MatchSummary[] | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let disposed = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const load = async () => {
      try {
        const list = await listMatches();
        if (!disposed) {
          setMatches(list);
          setError(null);
        }
      } catch (err) {
        if (!disposed) setError(String(err));
      }
    };
    const scheduleLoad = () => {
      clearTimeout(timer);
      timer = setTimeout(load, 300);
    };

    load();
    // After a (re)connection we may have missed events, so reload on "open" too.
    const close = persistentEventSource(
      () => allEventsURL,
      { match_event: scheduleLoad },
      (state) => state === "open" && scheduleLoad(),
    );

    return () => {
      disposed = true;
      clearTimeout(timer);
      close();
    };
  }, []);

  return { matches, error };
}

/** Current time, refreshed every interval ms while active. */
export function useNow(active: boolean, interval = 250) {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    if (!active) return;
    const id = setInterval(() => setNow(Date.now()), interval);
    return () => clearInterval(id);
  }, [active, interval]);
  return now;
}

/** The location hash as a path ("#/matches/x" → "/matches/x"). */
export function useHashPath() {
  const read = () => window.location.hash.replace(/^#/, "") || "/";
  const [path, setPath] = useState(read);
  useEffect(() => {
    const onChange = () => setPath(read());
    window.addEventListener("hashchange", onChange);
    return () => window.removeEventListener("hashchange", onChange);
  }, []);
  return path;
}
