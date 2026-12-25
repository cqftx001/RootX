-- The agent's own database. StreamHub's is never written to.
CREATE TABLE IF NOT EXISTS incident (
    incident_id    text PRIMARY KEY,
    reported_by    text NOT NULL,           -- the caller, or 'prometheus'
    request_key    text,                    -- chosen by the caller, for a request sent twice
    request_sha256 text,
    alert_key      text,                    -- labels and target
    incident       jsonb NOT NULL,
    scope          jsonb NOT NULL,
    status         text NOT NULL DEFAULT 'RECEIVED' CHECK (status IN ('RECEIVED')),
    received_at    timestamptz NOT NULL,
    last_seen_at   timestamptz NOT NULL,
    seen           integer NOT NULL DEFAULT 1,
    -- Only of an alert. Not reported any more is not the same as over: the exporter may be gone.
    missing_since  timestamptz,             -- Prometheus has answered without it from here
    missing_until  timestamptz,             -- to here, again and again
    quiet_since    timestamptz,             -- that took long enough: when it was last there. Now it is closed.
    UNIQUE (reported_by, request_key),
    CHECK ((request_key IS NULL) = (request_sha256 IS NULL)),
    CHECK (alert_key IS NOT NULL OR (missing_since IS NULL AND quiet_since IS NULL)),
    CHECK ((missing_since IS NULL) = (missing_until IS NULL))
);
CREATE INDEX IF NOT EXISTS incident_received ON incident (received_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS incident_firing ON incident (alert_key) WHERE quiet_since IS NULL;

-- That two incidents belong together is what a person said. Taking it back keeps the record of it.
CREATE TABLE IF NOT EXISTS incident_link (
    link_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    first_id     text NOT NULL REFERENCES incident,
    second_id    text NOT NULL REFERENCES incident,
    reason       text NOT NULL,
    linked_by    text NOT NULL,
    linked_at    timestamptz NOT NULL DEFAULT now(),
    split_reason text,
    split_by     text,
    split_at     timestamptz,
    CHECK (first_id < second_id),
    CHECK ((split_at IS NULL) = (split_by IS NULL) AND (split_at IS NULL) = (split_reason IS NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS incident_link_current
    ON incident_link (first_id, second_id) WHERE split_at IS NULL;
CREATE INDEX IF NOT EXISTS incident_link_second ON incident_link (second_id);
