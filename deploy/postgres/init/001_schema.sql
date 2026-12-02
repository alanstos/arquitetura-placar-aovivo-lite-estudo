-- Schema for the live scoreboard (runs once, on the first Postgres start).

-- Append-only log of canonical events, written by the persistence consumer (group A).
-- UNIQUE (match_id, sequence) + INSERT ... ON CONFLICT DO NOTHING makes reprocessing idempotent.
CREATE TABLE IF NOT EXISTS match_events (
    id             BIGSERIAL    PRIMARY KEY,
    event_id       UUID         NOT NULL,
    match_id       UUID         NOT NULL,
    sequence       BIGINT       NOT NULL CHECK (sequence > 0),
    type           TEXT         NOT NULL,
    minute         INT          NOT NULL DEFAULT 0,
    team           TEXT         NULL CHECK (team IN ('home', 'away')),
    player         TEXT         NULL,
    occurred_at    TIMESTAMPTZ  NOT NULL,
    schema_version INT          NOT NULL,
    payload        JSONB        NOT NULL DEFAULT '{}'::jsonb,
    received_at    TIMESTAMPTZ  NOT NULL DEFAULT now(),
    CONSTRAINT match_events_match_sequence_uq UNIQUE (match_id, sequence),
    CONSTRAINT match_events_event_id_uq UNIQUE (event_id)
);

CREATE INDEX IF NOT EXISTS match_events_type_idx ON match_events (match_id, type);

-- Read model (projection) of each match, updated by the persistence consumer
-- in the same transaction as the event insert. Used by GET /matches and /stats.
CREATE TABLE IF NOT EXISTS matches (
    match_id       UUID         PRIMARY KEY,
    home_team      TEXT         NOT NULL,
    away_team      TEXT         NOT NULL,
    kickoff_at     TIMESTAMPTZ  NOT NULL,
    status         TEXT         NOT NULL DEFAULT 'scheduled'
                   CHECK (status IN ('scheduled', 'live', 'half_time', 'finished')),
    home_score     INT          NOT NULL DEFAULT 0,
    away_score     INT          NOT NULL DEFAULT 0,
    last_sequence  BIGINT       NOT NULL DEFAULT 0,
    updated_at     TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS matches_status_idx ON matches (status, kickoff_at);
