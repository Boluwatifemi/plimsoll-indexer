-- Coverage bonds (plimsoll-contracts#268): a reporter locks a bond that is
-- forfeited if it stops reporting.
--
-- coverage_bond_events keeps every deposit and forfeiture as it was emitted.
-- coverage_bonds is the per-reporter summary the ingest transaction maintains:
-- balance is the contract's own balance_after from the newest event, so it is
-- right even if older events aged out of RPC before they were indexed; the
-- totals add up the events this indexer has seen.
CREATE TABLE coverage_bond_events (
    event_id      TEXT PRIMARY KEY,
    reporter      TEXT NOT NULL,
    kind          TEXT NOT NULL CHECK (kind IN ('deposit', 'forfeit')),
    amount        NUMERIC(40, 0) NOT NULL CHECK (amount >= 0),
    balance_after NUMERIC(40, 0) NOT NULL CHECK (balance_after >= 0),
    ledger        BIGINT NOT NULL,
    closed_at     TIMESTAMPTZ NOT NULL,
    tx_hash       TEXT NOT NULL DEFAULT '',
    contract      TEXT NOT NULL DEFAULT ''
);

CREATE INDEX coverage_bond_events_reporter
    ON coverage_bond_events (reporter, event_id COLLATE "C" DESC);

CREATE TABLE coverage_bonds (
    reporter        TEXT PRIMARY KEY,
    balance         NUMERIC(40, 0) NOT NULL,
    total_deposited NUMERIC(40, 0) NOT NULL DEFAULT 0,
    total_forfeited NUMERIC(40, 0) NOT NULL DEFAULT 0,
    forfeit_count   BIGINT NOT NULL DEFAULT 0,
    last_event_id   TEXT NOT NULL,
    updated_ledger  BIGINT NOT NULL,
    updated_at      TIMESTAMPTZ NOT NULL
);
