-- The Plimsoll protocol version (semver) each event was written under, from the
-- event's own protocol_version field (plimsoll-contracts#287).
--
-- NULL means the event did not say: contracts deployed before the field exists
-- do not send it, and rows the reconciler reads back from contract state have
-- no event at all. It is never filled in with a guess, so a later protocol
-- change can tell "written under 1.x" from "unknown".
ALTER TABLE raw_events ADD COLUMN protocol_version TEXT;
ALTER TABLE supply_snapshots ADD COLUMN protocol_version TEXT;
ALTER TABLE reserve_reports ADD COLUMN protocol_version TEXT;

-- Finds the events of one version, for example to replay them after a decoder
-- change. Partial, so it costs nothing until a contract sends the field.
CREATE INDEX raw_events_protocol_version
    ON raw_events (protocol_version, ledger)
    WHERE protocol_version IS NOT NULL;

-- LatestSupply reads its figure from this view, so the view carries the column
-- too. A materialized view cannot gain one in place; the rest is 0002 as is.
DROP MATERIALIZED VIEW latest_coverage;
CREATE MATERIALIZED VIEW latest_coverage AS
SELECT
    a.sac,
    s.amount        AS supply_amount,
    s.at_ledger     AS supply_ledger,
    s.posted_at     AS supply_posted_at,
    s.breakdown_hash,
    s.poster,
    s.tx_hash       AS supply_tx_hash,
    s.source        AS supply_source,
    s.protocol_version AS supply_protocol_version,
    COALESCE(r.tier, 0) AS tier,
    r.amount        AS report_amount,
    r.as_of,
    r.posted_at     AS report_posted_at,
    r.reporter,
    r.doc_hash,
    r.doc_uri,
    r.tx_hash       AS report_tx_hash,
    r.source        AS report_source,
    r.doc_check,
    r.protocol_version AS report_protocol_version
FROM assets a
LEFT JOIN LATERAL (
    SELECT amount, at_ledger, posted_at, breakdown_hash, poster, tx_hash, source, protocol_version
    FROM supply_snapshots
    WHERE sac = a.sac
    ORDER BY at_ledger DESC
    LIMIT 1
) s ON true
LEFT JOIN LATERAL (
    SELECT DISTINCT ON (tier)
           tier, amount, as_of, posted_at, reporter, doc_hash, doc_uri, tx_hash, source, doc_check, protocol_version
    FROM reserve_reports
    WHERE sac = a.sac
    ORDER BY tier, as_of DESC
) r ON true;

CREATE UNIQUE INDEX latest_coverage_sac_tier
    ON latest_coverage (sac, tier);
