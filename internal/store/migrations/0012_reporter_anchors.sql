-- The last check of each reporter's stellar.toml anchor: whether the domain the
-- reporter's account names on chain lists the account back. A table of its own
-- rather than columns on reporters, because checks and registry events are
-- written by different workers on different schedules.
CREATE TABLE reporter_anchors (
    address      TEXT PRIMARY KEY,
    status       TEXT NOT NULL CHECK (status IN ('verified', 'not_listed', 'no_home_domain', 'error')),
    home_domain  TEXT NOT NULL DEFAULT '',
    error        TEXT NOT NULL DEFAULT '',
    checked_at   TIMESTAMPTZ NOT NULL,
    verified_at  TIMESTAMPTZ
);
