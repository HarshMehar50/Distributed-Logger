-- Results are sorted by time. The id makes the order of events with the same time fixed, so that paging
-- neither skips nor repeats any.
CREATE INDEX log_events_time_idx ON log_events (logged_at, id);
CREATE INDEX log_events_service_idx ON log_events (service, logged_at, id);
CREATE INDEX log_events_trace_idx ON log_events (trace_id, logged_at, id) WHERE trace_id IS NOT NULL;

-- Problems are rare and searched for most, so they get a small index of their own.
CREATE INDEX log_events_problems_idx ON log_events (logged_at, id) WHERE level IN ('WARN', 'ERROR');

-- Finds text anywhere in a message, if it has at least three characters.
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE INDEX log_events_message_idx ON log_events USING gin (message gin_trgm_ops);
