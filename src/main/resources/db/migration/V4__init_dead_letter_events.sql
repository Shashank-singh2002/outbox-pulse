CREATE TABLE dead_letter_events (
    id UUID PRIMARY KEY,
    original_event_id VARCHAR(100),
    topic VARCHAR(128) NOT NULL,
    aggregate_id VARCHAR(100),
    payload TEXT NOT NULL,
    error_reason TEXT,
    status VARCHAR(32) NOT NULL,
    received_at TIMESTAMP WITH TIME ZONE NOT NULL,
    requeued_at TIMESTAMP WITH TIME ZONE
);

CREATE INDEX idx_dead_letter_events_status_received
    ON dead_letter_events (status, received_at DESC);
