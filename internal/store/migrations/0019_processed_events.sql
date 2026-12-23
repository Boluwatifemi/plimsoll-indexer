-- Event deduplication for ingestion restarts (#312). One row per decoded
-- contract event that has been applied, so replaying a page or restarting from
-- an older cursor skips events whose effects are already stored.
CREATE TABLE processed_events (
    event_id     TEXT PRIMARY KEY,
    event_type   TEXT NOT NULL,
    ledger       BIGINT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX processed_events_ledger ON processed_events (ledger);

-- Backfill events typed tables already hold, so an upgraded database does not
-- re-apply rows that were processed before this table existed.
INSERT INTO processed_events (event_id, event_type, ledger)
SELECT event_id, 'asset_listed', listed_ledger FROM assets
ON CONFLICT (event_id) DO NOTHING;

INSERT INTO processed_events (event_id, event_type, ledger)
SELECT event_id, 'supply_posted', posted_ledger FROM supply_snapshots WHERE source = 'event'
ON CONFLICT (event_id) DO NOTHING;

INSERT INTO processed_events (event_id, event_type, ledger)
SELECT event_id, 'reserve_posted', posted_ledger FROM reserve_reports WHERE source = 'event'
ON CONFLICT (event_id) DO NOTHING;

INSERT INTO processed_events (event_id, event_type, ledger)
SELECT updated_event_id, 'reporter_set', updated_ledger FROM reporters WHERE updated_event_id <> ''
ON CONFLICT (event_id) DO NOTHING;

INSERT INTO processed_events (event_id, event_type, ledger)
SELECT updated_event_id, 'stake_changed', updated_ledger FROM reporter_stakes
WHERE updated_event_id <> '' AND source = 'event'
ON CONFLICT (event_id) DO NOTHING;

INSERT INTO processed_events (event_id, event_type, ledger)
SELECT event_id, 'report_disputed', opened_ledger FROM disputes
ON CONFLICT (event_id) DO NOTHING;

INSERT INTO processed_events (event_id, event_type, ledger)
SELECT event_id, 'group_coverage_updated', ledger FROM asset_group_coverage
ON CONFLICT (event_id) DO NOTHING;

INSERT INTO processed_events (event_id, event_type, ledger)
SELECT updated_event_id, 'asset_group_set', updated_ledger FROM asset_groups
WHERE updated_event_id <> ''
ON CONFLICT (event_id) DO NOTHING;

INSERT INTO processed_events (event_id, event_type, ledger)
SELECT proposed_event_id, 'upgrade_proposed', proposed_ledger FROM time_locked_actions
ON CONFLICT (event_id) DO NOTHING;
