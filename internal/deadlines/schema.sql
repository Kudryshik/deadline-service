CREATE TABLE IF NOT EXISTS deadlines (
    id TEXT PRIMARY KEY DEFAULT gen_random_uuid()::text,
    user_id TEXT NOT NULL,
    title TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    due_at TIMESTAMPTZ NOT NULL,
    remind_before_minutes INTEGER NOT NULL CHECK (remind_before_minutes >= 0),
    completed BOOLEAN NOT NULL DEFAULT FALSE,
    version BIGINT NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS deadlines_user_idx ON deadlines(user_id, due_at);

CREATE TABLE IF NOT EXISTS outbox (
    id BIGSERIAL PRIMARY KEY,
    deadline_id TEXT NOT NULL,
    payload JSONB NOT NULL
);
