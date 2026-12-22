-- Which contract code emitted each event (#283), so a query or a replay can
-- select the events one version of a contract wrote. The Plimsoll contracts are
-- upgradable (propose_upgrade / execute_upgrade behind a ledger delay), and an
-- upgrade can change what an event means without changing its name.
--
-- contract_code_epochs is each contract's code history. An epoch starts after
-- the event id in starts_after and runs until the next epoch:
--
--   source 'event': an upgrade_executed event. starts_after is that event's
--                   id; the event itself is the last one the old code emits.
--   source 'chain': the live code, read from the contract instance at ledger.
--                   starts_after is the first event id of ledger + 1, since the
--                   read shows the code after that ledger closed.
--
-- version is the contract's own version() when it exports one and the epoch's
-- code is the live code; NULL otherwise. probed_at is when the live code was
-- last compared with the epoch, so an epoch is read from chain once.
CREATE TABLE contract_code_epochs (
    contract     TEXT NOT NULL,
    starts_after TEXT NOT NULL,
    wasm_hash    TEXT NOT NULL,
    version      INTEGER,
    source       TEXT NOT NULL,
    ledger       BIGINT NOT NULL,
    observed_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    probed_at    TIMESTAMPTZ,
    PRIMARY KEY (contract, starts_after)
);

-- The code behind each stored event. NULL when it is not known: the event is
-- older than every epoch the indexer has seen, and is never guessed.
ALTER TABLE raw_events ADD COLUMN contract_wasm_hash TEXT;
ALTER TABLE raw_events ADD COLUMN contract_version INTEGER;

-- Finds one version's events, for a query or a replay after a decoder change.
-- Partial, so it costs nothing for events whose code is unknown.
CREATE INDEX raw_events_contract_code
    ON raw_events (contract, contract_wasm_hash, id)
    WHERE contract_wasm_hash IS NOT NULL;
