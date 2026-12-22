-- Time-locked admin actions on the Plimsoll contracts (#285). Today these are
-- contract upgrades: the admin proposes a wasm hash, and it can be installed
-- once the ledger reaches executable_at_ledger. A new proposal replaces the
-- pending one and restarts the clock, so at most one action per contract is
-- pending.
--
-- status is pending until an upgrade_executed or upgrade_cancelled event from
-- the same contract resolves it, or a later proposal supersedes it.
CREATE TABLE time_locked_actions (
    proposed_event_id    TEXT PRIMARY KEY,
    contract             TEXT NOT NULL,
    action               TEXT NOT NULL,
    wasm_hash            TEXT NOT NULL,
    proposed_ledger      BIGINT NOT NULL,
    proposed_at          TIMESTAMPTZ NOT NULL,
    proposed_tx_hash     TEXT NOT NULL,
    executable_at_ledger BIGINT NOT NULL,
    status               TEXT NOT NULL,
    resolved_event_id    TEXT,
    resolved_ledger      BIGINT,
    resolved_at          TIMESTAMPTZ,
    resolved_tx_hash     TEXT
);

CREATE INDEX time_locked_actions_status
    ON time_locked_actions (status, executable_at_ledger, contract);
