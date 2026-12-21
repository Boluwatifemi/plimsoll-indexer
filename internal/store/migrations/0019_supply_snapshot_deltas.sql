ALTER TABLE supply_snapshots
    ADD COLUMN amount_delta NUMERIC(40, 0),
    ADD COLUMN is_checkpoint BOOLEAN;

WITH ordered AS (
    SELECT event_id, sac, amount,
           row_number() OVER (PARTITION BY sac ORDER BY at_ledger, event_id) AS position,
           lag(amount) OVER (PARTITION BY sac ORDER BY at_ledger, event_id) AS previous_amount
    FROM supply_snapshots
)
UPDATE supply_snapshots s
SET amount_delta = CASE
        WHEN (ordered.position - 1) % 100 = 0 THEN ordered.amount
        ELSE ordered.amount - ordered.previous_amount
    END,
    is_checkpoint = (ordered.position - 1) % 100 = 0
FROM ordered
WHERE s.event_id = ordered.event_id;

ALTER TABLE supply_snapshots
    ALTER COLUMN amount DROP NOT NULL,
    ALTER COLUMN amount_delta SET NOT NULL,
    ALTER COLUMN is_checkpoint SET NOT NULL;

UPDATE supply_snapshots SET amount = NULL;

CREATE OR REPLACE FUNCTION supply_snapshot_legacy_insert() RETURNS trigger AS $$
BEGIN
    IF NEW.amount_delta IS NULL THEN
        NEW.amount_delta := NEW.amount;
        NEW.is_checkpoint := true;
    END IF;
    NEW.amount := NULL;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER supply_snapshot_legacy_insert
    BEFORE INSERT ON supply_snapshots
    FOR EACH ROW EXECUTE FUNCTION supply_snapshot_legacy_insert();

CREATE VIEW supply_snapshot_values AS
WITH checkpoint_groups AS (
    SELECT event_id, sac, amount_delta, is_checkpoint, at_ledger, posted_at,
           breakdown_hash, poster, posted_ledger, tx_hash, source, protocol_version,
           sum(CASE WHEN is_checkpoint THEN 1 ELSE 0 END) OVER (
               PARTITION BY sac ORDER BY at_ledger, event_id
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS checkpoint_group
    FROM supply_snapshots
)
SELECT event_id, sac,
       sum(amount_delta) OVER (
           PARTITION BY sac, checkpoint_group ORDER BY at_ledger, event_id
           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
       ) AS amount,
       at_ledger, posted_at, breakdown_hash, poster, posted_ledger, tx_hash,
       source, protocol_version
FROM checkpoint_groups;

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
    FROM supply_snapshot_values
    WHERE sac = a.sac
    ORDER BY at_ledger DESC, event_id DESC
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
