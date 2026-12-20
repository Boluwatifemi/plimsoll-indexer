-- #277: Add suspended_at column to reporters table to track suspension state.
-- A suspension is a soft state: the reporter row stays so their past reports
-- still resolve, but they are currently suspended from posting new reports.
-- suspended_at is nil when the reporter is active, set when suspended,
-- cleared when unsuspended (e.g. by re-registering).
ALTER TABLE reporters ADD COLUMN suspended_at TIMESTAMPTZ;

-- Backfill: reporters that were revoked before this migration may effectively
-- be considered suspended until they re-register.
UPDATE reporters SET suspended_at = updated_at WHERE NOT active AND suspended_at IS NULL;
