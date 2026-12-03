CREATE TABLE IF NOT EXISTS traces (
    trace_id UUID PRIMARY KEY,
    start_time BIGINT NOT NULL,
    end_time BIGINT NOT NULL,
    root_service TEXT,
    root_operation TEXT,
    span_count INT NOT NULL DEFAULT 0,
    has_error BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE INDEX IF NOT EXISTS traces_start_idx ON traces (start_time);

CREATE TABLE IF NOT EXISTS spans (
    trace_id UUID NOT NULL REFERENCES traces(trace_id) ON DELETE CASCADE,
    span_id UUID NOT NULL,
    parent_span_id UUID,
    service TEXT NOT NULL,
    operation TEXT NOT NULL,
    start_time BIGINT NOT NULL,
    end_time BIGINT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('ok', 'error')),
    tags JSONB NOT NULL DEFAULT '{}',
    PRIMARY KEY (trace_id, span_id)
);
