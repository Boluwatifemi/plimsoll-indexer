-- Reporter addresses banned for good. A ban is permanent: the address can
-- never register again, so there is one row per address and no unban column.
-- GET /v1/reporters/banned pages this table newest ban first.
--
-- No released contract emits a ban event yet, and no contracts issue fixes its
-- shape. Like disputes (0005_disputes.sql), the table holds the facts such an
-- event has to carry, so ingesting it later is one decoder case and needs no
-- schema change. Until then the endpoint answers an empty page.
CREATE TABLE reporter_bans (
    address       TEXT PRIMARY KEY,
    reason        TEXT NOT NULL DEFAULT '',
    banned_ledger BIGINT NOT NULL,
    banned_at     TIMESTAMPTZ NOT NULL,
    event_id      TEXT NOT NULL UNIQUE,
    tx_hash       TEXT NOT NULL DEFAULT ''
);

CREATE INDEX reporter_bans_banned_at
    ON reporter_bans (banned_at DESC, address);
