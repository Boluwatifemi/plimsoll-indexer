CREATE TABLE raw_event_payloads (
    id         TEXT PRIMARY KEY,
    contract   TEXT NOT NULL,
    topics_xdr TEXT[] NOT NULL,
    value_xdr  TEXT NOT NULL
);

ALTER TABLE raw_events ADD COLUMN payload_id TEXT;

WITH compared AS (
    SELECT id, contract, topics_xdr, value_xdr,
           lag(topics_xdr) OVER (PARTITION BY contract ORDER BY id) AS previous_topics,
           lag(value_xdr) OVER (PARTITION BY contract ORDER BY id) AS previous_value
    FROM raw_events
),
starts AS (
    SELECT id, contract, topics_xdr, value_xdr,
           previous_topics IS DISTINCT FROM topics_xdr
               OR previous_value IS DISTINCT FROM value_xdr AS starts_payload
    FROM compared
),
groups AS (
    SELECT id, contract, topics_xdr, value_xdr,
           max(id) FILTER (WHERE starts_payload) OVER (
               PARTITION BY contract ORDER BY id
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS payload_id
    FROM starts
)
INSERT INTO raw_event_payloads (id, contract, topics_xdr, value_xdr)
SELECT id, contract, topics_xdr, value_xdr
FROM groups
WHERE id = payload_id;

WITH compared AS (
    SELECT id, contract, topics_xdr, value_xdr,
           lag(topics_xdr) OVER (PARTITION BY contract ORDER BY id) AS previous_topics,
           lag(value_xdr) OVER (PARTITION BY contract ORDER BY id) AS previous_value
    FROM raw_events
),
starts AS (
    SELECT id, contract, topics_xdr, value_xdr,
           previous_topics IS DISTINCT FROM topics_xdr
               OR previous_value IS DISTINCT FROM value_xdr AS starts_payload
    FROM compared
),
groups AS (
    SELECT id,
           max(id) FILTER (WHERE starts_payload) OVER (
               PARTITION BY contract ORDER BY id
               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
           ) AS payload_id
    FROM starts
)
UPDATE raw_events e
SET payload_id = groups.payload_id
FROM groups
WHERE e.id = groups.id;

ALTER TABLE raw_events
    ALTER COLUMN topics_xdr DROP NOT NULL,
    ALTER COLUMN value_xdr DROP NOT NULL,
    ALTER COLUMN payload_id SET NOT NULL,
    ADD CONSTRAINT raw_events_payload_id_fkey
        FOREIGN KEY (payload_id) REFERENCES raw_event_payloads (id);

UPDATE raw_events SET topics_xdr = NULL, value_xdr = NULL;

CREATE OR REPLACE FUNCTION raw_event_legacy_insert() RETURNS trigger AS $$
BEGIN
    IF NEW.payload_id IS NULL THEN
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

CREATE TRIGGER raw_event_legacy_insert
    BEFORE INSERT ON raw_events
    FOR EACH ROW EXECUTE FUNCTION raw_event_legacy_insert();
