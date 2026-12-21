ALTER TABLE supply_snapshots
    ALTER COLUMN amount_delta SET DEFAULT 0,
    ALTER COLUMN is_checkpoint SET DEFAULT true;

ALTER TABLE raw_events
    ALTER COLUMN payload_id SET DEFAULT '';

CREATE OR REPLACE FUNCTION supply_snapshot_legacy_insert() RETURNS trigger AS $$
BEGIN
    IF NEW.amount IS NOT NULL THEN
        NEW.amount_delta := NEW.amount;
        NEW.is_checkpoint := true;
    END IF;
    NEW.amount := NULL;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION raw_event_legacy_insert() RETURNS trigger AS $$
BEGIN
    IF NEW.payload_id IS NULL OR NEW.payload_id = '' THEN
        NEW.payload_id := NEW.id;
        INSERT INTO raw_event_payloads (id, contract, topics_xdr, value_xdr)
        VALUES (NEW.id, NEW.contract, COALESCE(NEW.topics_xdr, ARRAY[]::text[]), COALESCE(NEW.value_xdr, ''))
        ON CONFLICT (id) DO NOTHING;
    END IF;
    NEW.topics_xdr := NULL;
    NEW.value_xdr := NULL;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;
