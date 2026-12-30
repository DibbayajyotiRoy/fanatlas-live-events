-- Append-only: rows are never updated or deleted, match state is derived from them.
CREATE TABLE IF NOT EXISTS events (
    seq         BIGSERIAL PRIMARY KEY,      -- arrival order; the stream cursor
    match_id    TEXT NOT NULL,
    event_id    TEXT NOT NULL,              -- provider's id
    type        TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,       -- provider's match clock; match order
    data        JSONB NOT NULL DEFAULT '{}',
    late        BOOLEAN NOT NULL,           -- arrived after an event with a later occurred_at
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (match_id, event_id)
);

CREATE INDEX IF NOT EXISTS events_match_order ON events (match_id, occurred_at, seq);
-- a match's newest seq (the state cache asks on every request) and its replay; without it an older
-- match makes Postgres walk back through every later row of every match
CREATE INDEX IF NOT EXISTS events_match_seq ON events (match_id, seq);

-- Same id redelivered with a different payload: kept for a human to look at.
CREATE TABLE IF NOT EXISTS ingest_conflicts (
    id          BIGSERIAL PRIMARY KEY,
    match_id    TEXT NOT NULL,
    event_id    TEXT NOT NULL,
    type        TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    data        JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- the duplicate-conflict check runs while the append lock is held, so it must not scan the table
CREATE INDEX IF NOT EXISTS ingest_conflicts_event ON ingest_conflicts (match_id, event_id);
