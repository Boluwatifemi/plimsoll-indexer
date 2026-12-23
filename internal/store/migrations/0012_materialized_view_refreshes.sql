-- One row per materialized view rebuild an operator asked for through
-- POST /v1/admin/materialized-views/{name}/refresh. Ingestion's own refresh
-- after each batch is not recorded here: this is the audit trail for manual
-- rebuilds, and GET /v1/admin/materialized-views reports the latest one.
CREATE TABLE materialized_view_refreshes (
    id            BIGSERIAL PRIMARY KEY,
    view_name     TEXT NOT NULL,
    is_concurrent BOOLEAN NOT NULL,
    triggered_by  TEXT NOT NULL,
    started_at    TIMESTAMPTZ NOT NULL,
    duration_ms   BIGINT NOT NULL
);

CREATE INDEX materialized_view_refreshes_view
    ON materialized_view_refreshes (view_name, started_at DESC, id DESC);
