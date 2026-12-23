-- Rows for every table, as a database in production has them. The migration
-- compatibility check loads this into the schema of the base branch before it
-- applies the new migrations, so one that only works on empty tables fails.
--
-- When a migration adds a table, add a row for it here:
-- TestProductionSeedFillsEveryTable fails until it has one.

INSERT INTO ingest_cursor (name, cursor, ledger) VALUES ('plimsoll-events', '0000000429496729600-0000000001', 120);

INSERT INTO assets (sac, code, issuer, listed_ledger, listed_at, event_id) VALUES
    ('CSAC1', 'PUSD', 'GISSUER', 100, '2026-10-01T00:00:00Z', 'asset-1'),
    ('CSAC2', 'PEUR', 'GISSUER', 101, '2026-10-01T00:00:05Z', 'asset-2');

INSERT INTO supply_snapshots (event_id, sac, amount, at_ledger, breakdown_hash, poster, posted_ledger, posted_at, tx_hash) VALUES
    ('supply-1', 'CSAC1', 9999000000000, 110, 'hash-1', 'GPOSTER', 111, '2026-10-02T00:00:00Z', 'tx-1'),
    ('supply-2', 'CSAC1', 9998000000000, 120, 'hash-2', 'GPOSTER', 121, '2026-10-03T00:00:00Z', 'tx-2');
INSERT INTO breakdowns (hash, sac, body) VALUES ('hash-1', 'CSAC1', '{"total":"9999000000000"}'), ('hash-2', 'CSAC1', '{"total":"9998000000000"}');

INSERT INTO reserve_reports (event_id, sac, tier, amount, as_of, reporter, doc_hash, doc_uri, posted_ledger, posted_at, tx_hash) VALUES
    ('report-1', 'CSAC1', 1, 9000000000000, '2026-10-01T12:00:00Z', 'GREPORTER', 'doc-1', 'https://issuer.example/1', 112, '2026-10-02T01:00:00Z', 'tx-3'),
    ('report-2', 'CSAC1', 1, 9100000000000, '2026-10-02T12:00:00Z', 'GREPORTER', 'doc-2', 'https://issuer.example/2', 122, '2026-10-03T01:00:00Z', 'tx-4'),
    ('report-3', 'CSAC1', 3, 9100000000000, '2026-10-02T12:00:00Z', 'GAUDITOR', 'doc-2', '', 123, '2026-10-03T02:00:00Z', 'tx-5');
INSERT INTO raw_events (id, contract, ledger, closed_at, tx_hash, topics_xdr, value_xdr) VALUES
    ('supply-1', 'CLEDGER', 111, '2026-10-02T00:00:00Z', 'tx-1', '{AAAA}', 'AAAA'),
    ('report-1', 'CLEDGER', 112, NULL, 'tx-3', '{AAAA,BBBB}', 'AAAA');
INSERT INTO contract_code_epochs (contract, starts_after, wasm_hash, source, ledger) VALUES ('CLEDGER', '', 'wasm-1', 'probe', 100);
INSERT INTO time_locked_actions (proposed_event_id, contract, action, wasm_hash, proposed_ledger, proposed_at, proposed_tx_hash, executable_at_ledger, status)
    VALUES ('upgrade-1', 'CLEDGER', 'upgrade', 'wasm-2', 115, '2026-10-02T02:00:00Z', 'tx-6', 2000, 'pending');

INSERT INTO reporters (address, role, name, active, updated_ledger, updated_at) VALUES
    ('GREPORTER', 1, 'Issuer', true, 100, '2026-10-01T00:00:00Z'),
    ('GAUDITOR', 3, 'Auditor', false, 105, '2026-10-01T00:00:30Z');
INSERT INTO reporter_suspensions (address, suspended_until) VALUES ('GREPORTER', '2026-10-03T00:00:00Z');
INSERT INTO reporter_stakes (address, stake, updated_ledger, updated_at, source) VALUES ('GAUDITOR', 5000000000, 105, '2026-10-01T00:00:30Z', 'event');
INSERT INTO reporter_anchors (address, status, checked_at) VALUES ('GREPORTER', 'not_listed', '2026-10-02T00:00:00Z');
INSERT INTO reporter_bans (address, reason, banned_ledger, banned_at, event_id, tx_hash)
    VALUES ('GBANNED', 'fraudulent reports', 117, '2026-10-02T02:30:00Z', 'ban-1', 'tx-7');
INSERT INTO reporter_delegations (reporter, delegate, set_event_id, set_ledger, set_at, set_tx_hash, ended_event_id, ended_ledger, ended_at, ended_tx_hash, end_reason) VALUES
    ('GREPORTER', 'GHOTWALLET1', 'delegate-1', 106, '2026-10-01T00:01:00Z', 'tx-8', 'delegate-2', 107, '2026-10-01T00:02:00Z', 'tx-9', 'replaced'),
    ('GREPORTER', 'GHOTWALLET2', 'delegate-2', 107, '2026-10-01T00:02:00Z', 'tx-9', NULL, NULL, NULL, NULL, NULL);
INSERT INTO coverage_bond_events (event_id, reporter, kind, amount, balance_after, ledger, closed_at, tx_hash, contract) VALUES
    ('bond-1', 'GREPORTER', 'deposit', 1000000000, 1000000000, 108, '2026-10-01T00:03:00Z', 'tx-10', 'CREGISTRY'),
    ('bond-2', 'GREPORTER', 'forfeit', 250000000, 750000000, 116, '2026-10-02T02:10:00Z', 'tx-11', 'CREGISTRY');
INSERT INTO coverage_bonds (reporter, balance, total_deposited, total_forfeited, forfeit_count, last_event_id, updated_ledger, updated_at)
    VALUES ('GREPORTER', 750000000, 1000000000, 250000000, 1, 'bond-2', 116, '2026-10-02T02:10:00Z');

INSERT INTO disputes (event_id, sac, report_as_of, reporter, disputer, status, opened_ledger, opened_at)
    VALUES ('dispute-1', 'CSAC1', '2026-10-01T12:00:00Z', 'GREPORTER', 'GDISPUTER', 'open', 118, '2026-10-02T03:00:00Z');
INSERT INTO watcher_subscriptions (sac, reporter, as_of, disputer, status, opened_ledger, opened_at)
    VALUES ('CSAC1', 'GREPORTER', '2026-10-01T12:00:00Z', 'GDISPUTER', 'open', 118, '2026-10-02T03:00:00Z');
INSERT INTO vaults (sac, vault_address, reserve_balance, threshold_bps) VALUES ('CSAC1', 'CVAULT', 7500000000, 10000);
INSERT INTO asset_diversity (sac, reporters, tiers, reports, hhi_bps, top_reporter, top_reporter_bps, last_event_id, computed_ledger, computed_at)
    VALUES ('CSAC1', 2, 2, 3, 5555, 'GREPORTER', 6667, 'report-3', 123, '2026-10-03T02:00:00Z');
INSERT INTO asset_groups (group_id, min_coverage_bps, active, updated_ledger, updated_event_id, updated_at) VALUES ('group-1', 10000, true, 119, 'group-event-1', '2026-10-02T04:00:00Z');
INSERT INTO asset_group_members (group_id, sac) VALUES ('group-1', 'CSAC1'), ('group-1', 'CSAC2');
INSERT INTO asset_group_coverage (event_id, group_id, coverage_bps, covered, ledger, closed_at) VALUES ('group-event-2', 'group-1', 9100, false, 120, '2026-10-02T04:00:05Z');

INSERT INTO issuer_toml_snapshots (issuer, home_domain, sha256_hash, checked_at) VALUES
    ('GISSUER', 'issuer.example', 'toml-1', '2026-10-01T00:00:00Z'), ('GISSUER', 'issuer.example', 'toml-2', '2026-10-02T00:00:00Z');
INSERT INTO attestation_documents (sac, url, hash, first_seen_at, last_seen_at) VALUES ('CSAC1', 'https://issuer.example/reserves.pdf', 'att-1', '2026-10-01T00:00:00Z', '2026-10-02T00:00:00Z');

INSERT INTO processed_events (event_id, event_type, ledger) VALUES
    ('seed-event-1', 'asset_listed', 100);
INSERT INTO api_keys (key_hash) VALUES ('key-hash');
INSERT INTO webhooks (url, secret_hash, secret_ciphertext, owner_key_hash) VALUES ('https://receiver.example/a', 'secret-hash', '\x00', 'key-hash');
INSERT INTO webhook_deliveries (webhook_id, event, delivery_latency_ms, attempted_at) SELECT id, 'issuer_toml_changed', 12, '2026-10-02T00:00:00Z' FROM webhooks;
INSERT INTO webhook_dlq (webhook_id, payload, last_error, attempts) SELECT id, '{}', 'webhook returned status 500', 4 FROM webhooks;
INSERT INTO coverage_webhooks (url, sac, min_bps, min_tier) VALUES ('https://receiver.example/b', 'CSAC1', 9500, 1);
INSERT INTO coverage_webhook_deliveries (webhook_id, payload) SELECT id, '{}' FROM coverage_webhooks;
INSERT INTO materialized_view_refreshes (view_name, is_concurrent, triggered_by, started_at, duration_ms)
    VALUES ('latest_coverage', true, 'api', '2026-10-02T05:00:00Z', 42);
INSERT INTO webhook_delivery_queue (url, payload, next_retry_at) VALUES ('https://receiver.example/a', '{}', '2026-10-02T06:00:00Z');

REFRESH MATERIALIZED VIEW latest_coverage;
