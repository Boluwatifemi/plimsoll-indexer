-- Asset groups: related assets under one coverage policy, from the coverage
-- ledger's group events (plimsoll-contracts#247). The basis point columns are
-- BIGINT because the contract's figure is an unsigned 32-bit integer.
CREATE TABLE asset_groups (
    group_id         TEXT PRIMARY KEY,
    min_coverage_bps BIGINT NOT NULL,
    -- false once the group is removed; the row stays so that replaying an older
    -- asset_group_set cannot bring the group back.
    active           BOOLEAN NOT NULL,
    updated_ledger   BIGINT NOT NULL,
    updated_event_id TEXT NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL
);

-- The current members only. sac has no foreign key: a group may name an asset
-- whose listing has not been indexed.
CREATE TABLE asset_group_members (
    group_id TEXT NOT NULL REFERENCES asset_groups (group_id) ON DELETE CASCADE,
    sac      TEXT NOT NULL,
    PRIMARY KEY (group_id, sac)
);
CREATE INDEX asset_group_members_sac ON asset_group_members (sac);

-- Every group-level coverage figure. group_id has no foreign key, so a figure
-- is kept when the event that created its group was missed.
CREATE TABLE asset_group_coverage (
    event_id     TEXT PRIMARY KEY,
    group_id     TEXT NOT NULL,
    coverage_bps BIGINT NOT NULL,
    covered      BOOLEAN NOT NULL,
    ledger       BIGINT NOT NULL,
    closed_at    TIMESTAMPTZ NOT NULL,
    tx_hash      TEXT NOT NULL DEFAULT ''
);
CREATE INDEX asset_group_coverage_latest ON asset_group_coverage (group_id, ledger DESC, event_id DESC);
