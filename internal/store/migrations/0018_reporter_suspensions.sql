CREATE TABLE reporter_suspensions (
    address         TEXT PRIMARY KEY REFERENCES reporters(address) ON DELETE CASCADE,
    suspended_until TIMESTAMPTZ NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
