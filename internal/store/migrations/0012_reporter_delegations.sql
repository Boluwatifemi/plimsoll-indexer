-- Reporter delegations (plimsoll-contracts#131): a reporter appoints a hot
-- wallet that may post reports on its behalf.
--
-- One row per delegate_set event. A row is active until ended_* is filled in,
-- either by delegate_revoked (end_reason 'revoked') or by the reporter setting
-- another delegate (end_reason 'replaced'). The partial unique index keeps at
-- most one active delegate per reporter, which is what the contract allows.
CREATE TABLE reporter_delegations (
    id             BIGSERIAL PRIMARY KEY,
    reporter       TEXT NOT NULL,
    delegate       TEXT NOT NULL,
    set_event_id   TEXT NOT NULL UNIQUE,
    set_ledger     BIGINT NOT NULL,
    set_at         TIMESTAMPTZ NOT NULL,
    set_tx_hash    TEXT NOT NULL DEFAULT '',
    ended_event_id TEXT,
    ended_ledger   BIGINT,
    ended_at       TIMESTAMPTZ,
    ended_tx_hash  TEXT,
    end_reason     TEXT CHECK (end_reason IN ('revoked', 'replaced')),
    CHECK ((ended_event_id IS NULL) = (end_reason IS NULL))
);

CREATE UNIQUE INDEX reporter_delegations_one_active
    ON reporter_delegations (reporter) WHERE ended_event_id IS NULL;

-- GET /v1/reporters/{address}/delegation reads a reporter's history newest
-- first, and the reporters that currently delegate to an address.
CREATE INDEX reporter_delegations_reporter_history
    ON reporter_delegations (reporter, set_event_id COLLATE "C" DESC);
CREATE INDEX reporter_delegations_active_delegate
    ON reporter_delegations (delegate) WHERE ended_event_id IS NULL;
