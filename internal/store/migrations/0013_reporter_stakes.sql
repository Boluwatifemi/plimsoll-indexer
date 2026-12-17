-- Each reporter's stake as tracked by the reporter registry, from its
-- stake_changed events and, after an ingestion gap, from stake_of.
--
-- A table of its own rather than a column on reporters: a stake can be seen
-- before the registration that goes with it. No row means the stake is not
-- known, which is different from a stake of zero.
CREATE TABLE reporter_stakes (
    address          TEXT PRIMARY KEY,
    stake            NUMERIC(40, 0) NOT NULL,
    updated_ledger   BIGINT NOT NULL,
    updated_event_id TEXT NOT NULL DEFAULT '',
    updated_at       TIMESTAMPTZ NOT NULL,
    -- 'event' or 'chain', as on supply_snapshots.
    source           TEXT NOT NULL
);
