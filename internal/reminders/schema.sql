CREATE TABLE IF NOT EXISTS reminders (
    deadline_id TEXT PRIMARY KEY,
    user_id TEXT NOT NULL,
    title TEXT NOT NULL,
    remind_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'sent', 'cancelled')),
    is_read BOOLEAN NOT NULL DEFAULT FALSE,
    sent_at TIMESTAMPTZ,
    version BIGINT NOT NULL
);
CREATE INDEX IF NOT EXISTS reminders_due_idx ON reminders(remind_at) WHERE status = 'pending';
CREATE INDEX IF NOT EXISTS reminders_user_idx ON reminders(user_id);
