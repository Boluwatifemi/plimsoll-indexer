# Plimsoll Indexer Operational Playbook

This playbook documents common failure modes, diagnostic steps, and recovery procedures for running the Plimsoll indexer service in production.

## Table of Contents

- [1. Database Connection and Migration Failures](#1-database-connection-and-migration-failures)
- [2. RPC Drift and Node Lag](#2-rpc-drift-and-node-lag)
- [3. Supply Poster Stalls and Backpressure](#3-supply-poster-stalls-and-backpressure)
- [4. Event Ingestion Gaps and Replay Recovery](#4-event-ingestion-gaps-and-replay-recovery)
- [5. API Latency and Connection Pool Saturation](#5-api-latency-and-connection-pool-saturation)

---

## 1. Database Connection and Migration Failures

### Symptom
The indexer fails to start with errors such as `database connection refused`, `password authentication failed`, or migration mismatch errors (e.g. hash verification or schema version mismatch).

### Diagnosis
1. Verify `DATABASE_URL` and `DATABASE_PASSWORD` environment variables.
2. Check PostgreSQL service health, listener ports, and max connection limits:
   ```bash
   pg_isready -d "$DATABASE_URL"
   ```
3. Run `plimsoll-indexer migrate -dry-run` to inspect pending or conflicting migrations without altering the database.

### Recovery Steps
1. Ensure the PostgreSQL instance is reachable and credentials are correct.
2. If schema migrations are pending or interrupted, run the migration tool explicitly:
   ```bash
   plimsoll-indexer migrate
   ```
3. If an advisory lock timeout occurs, check for long-running transactions or stuck indexer processes:
   ```sql
   SELECT pid, query, state, age(clock_timestamp(), query_start) FROM pg_stat_activity WHERE datname = current_database();
   ```

---

## 2. RPC Drift and Node Lag

### Symptom
Prometheus metrics show high RPC drift (`plimsoll_rpc_drift_ledgers`), or the log outputs warnings about endpoints falling behind the network tip.

### Diagnosis
1. Inspect the `/metrics` endpoint for `plimsoll_rpc_drift_ledgers` or check application logs for `rpc-drift` job warnings.
2. Query the RPC endpoints directly using JSON-RPC or curl to check ledger sequence numbers across configured backup nodes.

### Recovery Steps
1. Verify network connectivity to all configured `RPC_URLS`.
2. If a specific RPC node is lagging or returning errors, temporarily remove or deprioritize it in the environment configuration (`RPC_URLS`) and restart or reload the service.
3. Increase `MAX_RPC_DRIFT_LEDGERS` if upstream providers experience transient consensus delays.

---

## 3. Supply Poster Stalls and Backpressure

### Symptom
Supply snapshots are not posting on time, or logs indicate transaction submission failures from the supply poster worker.

### Diagnosis
1. Check the account balance and sequence number of the signing account used by the supply poster.
2. Check transaction simulation errors in logs or check Soroban fee rates.
3. Review `docs/runbook-poster-drain.md` for queue draining procedures.

### Recovery Steps
1. Ensure the poster account is adequately funded with native XLM for transaction fees.
2. If transaction submission encounters congestion or sequence number gaps, verify nonce alignment and fee settings.
3. If necessary, drain or reset the poster queue as described in `docs/runbook-poster-drain.md`.

---

## 4. Event Ingestion Gaps and Replay Recovery

### Symptom
Certain events are missing from database queries or API responses due to transient RPC outages or decoder adjustments.

### Diagnosis
1. Check ingestion logs for errors around specific ledger ranges.
2. Use `reindex` dry run to inspect affected row counts:
   ```bash
   plimsoll-indexer reindex --from-ledger <LEDGER> --dry-run
   ```

### Recovery Steps
1. To replay stored raw events with an updated decoder without touching the ingest cursor:
   ```bash
   plimsoll-indexer replay
   ```
2. To re-fetch and upsert a specific ledger range from the RPC:
   ```bash
   plimsoll-indexer replay -from <START_LEDGER> -to <END_LEDGER>
   ```
3. To fully wipe and rebuild event indices from a given ledger:
   ```bash
   plimsoll-indexer reindex --from-ledger <LEDGER>
   ```

---

## 5. API Latency and Connection Pool Saturation

### Symptom
HTTP API endpoints return `503 Service Unavailable` or requests time out under high load.

### Diagnosis
1. Check active database connections and connection pool saturation in Prometheus metrics (`pgx_pool_*`).
2. Inspect access logs for slow queries or heavy batch request payloads.

### Recovery Steps
1. Adjust database pool sizing via `DATABASE_MAX_CONNS` if Postgres capacity permits.
2. Ensure read replicas are utilized if configured.
3. Scale horizontally behind a load balancer if HTTP request volume exceeds single-node capacity.
