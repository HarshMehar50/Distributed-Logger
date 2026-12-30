-- The indexes for searching are added together with the search API.
CREATE TABLE log_events (
    -- Set by the client. Being unique is what stops redelivered events from being stored twice.
    id          uuid        PRIMARY KEY,
    logged_at   timestamptz NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    level       text        NOT NULL CHECK (level IN ('TRACE', 'DEBUG', 'INFO', 'WARN', 'ERROR')),
    service     text        NOT NULL,
    instance    text        NOT NULL,
    message     text        NOT NULL,
    trace_id    text,
    stack_trace text,
    attributes  jsonb       NOT NULL DEFAULT '{}'
);
