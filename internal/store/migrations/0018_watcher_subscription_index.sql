-- #287: Track on-chain watchers per asset.
-- When a report is disputed, the watcher (disputer) is recorded against the
-- asset and report. This table indexes those watcher subscriptions so the API
-- can query which watchers have challenged which reports.
--
-- Events tracked:
--   report_disputed: the watcher who challenged the report
--   dispute_resolved: clears the subscription when resolved

CREATE TABLE IF NOT EXISTS watcher_subscriptions (
    id          BIGSERIAL PRIMARY KEY,
    sac         TEXT NOT NULL,
    reporter    TEXT NOT NULL,
    as_of       TIMESTAMPTZ NOT NULL,
    disputer    TEXT NOT NULL,
    hold_until_ledger INTEGER NOT NULL DEFAULT 0,
    status      TEXT NOT NULL DEFAULT 'open',  -- 'open' or 'resolved'
    opened_ledger INTEGER NOT NULL DEFAULT 0,
    opened_at   TIMESTAMPTZ NOT NULL,
    resolved_ledger INTEGER,
    resolved_at TIMESTAMPTZ,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (sac, reporter, disputer, as_of)
);

-- Indexes for common query patterns.
CREATE INDEX IF NOT EXISTS watcher_subscriptions_sac_idx ON watcher_subscriptions (sac);
CREATE INDEX IF NOT EXISTS watcher_subscriptions_reporter_idx ON watcher_subscriptions (reporter);
CREATE INDEX IF NOT EXISTS watcher_subscriptions_disputer_idx ON watcher_subscriptions (disputer);
CREATE INDEX IF NOT EXISTS watcher_subscriptions_status_idx ON watcher_subscriptions (status);
