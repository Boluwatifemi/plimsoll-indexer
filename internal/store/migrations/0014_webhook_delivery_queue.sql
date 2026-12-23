CREATE TABLE IF NOT EXISTS webhook_delivery_queue (
    id BIGSERIAL PRIMARY KEY,
    url TEXT NOT NULL,
    payload TEXT NOT NULL,
    attempts INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 5,
    next_retry_at TIMESTAMPTZ NOT NULL,
    last_error TEXT,
    dead BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_webhook_delivery_queue_pending ON webhook_delivery_queue (next_retry_at) WHERE NOT dead;
CREATE INDEX IF NOT EXISTS idx_webhook_delivery_queue_dead ON webhook_delivery_queue (dead) WHERE dead;
