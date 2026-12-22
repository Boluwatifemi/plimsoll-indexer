-- Merkle root of the reserve evidence a reporter attached to the report, 64 hex
-- characters. NULL when the report carries none, which is every report posted
-- before the contracts accept a proof.
ALTER TABLE reserve_reports ADD COLUMN proof_hash TEXT;

-- GET /v1/assets/{sac}/proof reads the newest report that has one.
CREATE INDEX reserve_reports_proof ON reserve_reports (sac, as_of DESC) WHERE proof_hash IS NOT NULL;
