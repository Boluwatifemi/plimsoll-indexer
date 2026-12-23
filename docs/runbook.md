# Operations runbook

How to run, watch and recover the Plimsoll indexer. Everything here is read
from the code in this repository; variable names and defaults come from
`internal/config/config.go` and `.env.example`.

## What is running

One process (`cmd/plimsoll-indexer`) runs these jobs and an HTTP server on
`PORT` (default `8080`):

| Job | Log field `job` | Interval | Needs a key |
| --- | --- | --- | --- |
| Event ingester | `ingest` | `INGEST_INTERVAL` (10s) | no |
| Reporter watcher | `reporters` | `REPORTER_INTERVAL` (5s, about one ledger) | no |
| State reconciler | `reconcile` | `RECONCILE_INTERVAL` (15m) | no |
| stellar.toml sync | `toml` | checked every minute, each asset refreshed every `TOML_INTERVAL` (6h) | no |
| Coverage alerts | `webhooks` | `WEBHOOK_INTERVAL` (1m) | no |
| Supply poster | `poster` | `POST_INTERVAL` (15m), reposts after `REPOST_AFTER` (6h) | yes, `SUPPLY_POSTER_SECRET` |
| RPC drift monitor | `rpc-drift` | `INGEST_INTERVAL` (10s) | no |
| Keep-awake | `keepawake` | `KEEP_AWAKE_INTERVAL` (10m) | no |

Ingest, the reporter watcher and reconcile run once before the server starts
listening. A job that
returns an error is logged as `job failed` with `err` and retried on its next
tick; it does not stop the process. The process exits non-zero if the
environment fails validation, the database cannot be opened, or the HTTP server
fails.

For deployments with many assets or heavy traffic, see the
[performance tuning guide](performance.md).

## Configuration

Required: `DATABASE_URL`, `COVERAGE_LEDGER_ID`, `REPORTER_REGISTRY_ID`. Before
touching the database, RPC or listener, the indexer validates every variable
documented below and prints a table of variable, expected type, current value
(redacted for secrets) and error, then exits 1 if anything is wrong.

| Variable | Default | Notes |
| --- | --- | --- |
| `NETWORK` | `testnet` | Preset: `testnet`, `mainnet` or `standalone`. Sets the next three defaults. |
| `STELLAR_RPC_URL` | preset | Required for `mainnet` (no public SDF RPC). |
| `STELLAR_RPC_URLS` | empty | Extra RPC endpoints, comma separated, compared with `STELLAR_RPC_URL` for ledger drift. |
| `MAX_RPC_DRIFT_LEDGERS` | `10` | How far the RPC endpoints may differ before the drift monitor logs a warning. |
| `HORIZON_URL` | preset | |
| `STELLAR_NETWORK_PASSPHRASE` | preset | Must match the network, or signed posts are rejected. |
| `HORIZON_CHECK_URL` | empty | Second, independently operated Horizon. Empty disables the cross-check. |
| `BOND_CONTRACT_ID` | empty | Contract that emits coverage bond events. Set it to index bond deposits and forfeitures; look for `coverage bond indexing enabled` at startup. |
| `START_LEDGER` | `0` | First ledger to ingest. `0` or a ledger in the future means "latest"; older than RPC retention is clamped. |
| `SUPPLY_POSTER_SECRET` | empty | Empty runs read-only. Never log or share it. Ignored when `SUPPLY_POSTER_SECRET_NAME` is set. |
| `SECRETS_PROVIDER` | `env` | `env`, `ssm` (AWS Systems Manager Parameter Store) or `gcp` (GCP Secret Manager). |
| `SUPPLY_POSTER_SECRET_NAME` | empty | SSM parameter or GCP secret holding the poster secret. Empty keeps `SUPPLY_POSTER_SECRET`. |
| `DATABASE_PASSWORD_SECRET_NAME` | empty | SSM parameter or GCP secret holding the database password. Empty keeps the password in `DATABASE_URL`. |
| `DATABASE_POOL_MAX_CONNS` | `0` | Maximum Postgres connections in the pool. `0` keeps the pgx default (max(4, NumCPU)). |
| `DATABASE_POOL_MAX_CONN_IDLE_TIME` | `30m` | How long a pooled connection may sit idle before it is closed. `0` keeps the pgx default (30m). |
| `DATABASE_AUTO_MIGRATE` | `true` | Apply pending schema migrations on startup. Set `false` when migrations run as a separate step. |
| `API_KEY_AUTH_ENABLED` | `false` | Require `X-Api-Key` on premium endpoints (stats, batch, export, analytics, vault, audit and `/v1/events`). Create keys with `plimsoll-indexer keygen`. |
| `REPORTER_STALE_THRESHOLD` | `720h` | Warn once per ingest cycle when an active reporter's newest report `as_of` is older than this duration. `0` disables the check. |
| `SUPPLY_POSTER_SECRET` | empty | Empty runs read-only. Never log or share it. |
| `WEBHOOK_ADMIN_TOKEN` | empty | Enables authenticated webhook management when set with `WEBHOOK_ENCRYPTION_KEY`. |
| `WEBHOOK_API_KEYS` | empty | Optional comma-separated owner API keys; each can delete only its own webhooks. |
| `SHUTDOWN_TIMEOUT` | `30s` | Maximum time to drain in-flight jobs and stop HTTP connections. |
| `WEBHOOK_ENCRYPTION_KEY` | empty | Base64-encoded 32-byte key (`openssl rand -base64 32`); keep stable to preserve webhook delivery. |

| `WEBHOOK_ADMIN_TOKEN` | empty | Enables authenticated webhook management for both the issuer TOML subscriptions and the coverage alerts. |
| `WEBHOOK_ENCRYPTION_KEY` | empty | Base64-encoded 32-byte key (`openssl rand -base64 32`) for TOML subscription secrets; keep stable to preserve webhook delivery. |
| `WEBHOOK_SIGNING_SECRET` | empty | HMAC-SHA256 key for coverage alert deliveries; needs `WEBHOOK_ADMIN_TOKEN`. |
| `PORT` | `8080` | |
| `CORS_ORIGINS` | `*` | Comma separated. |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`. Logs are JSON on stdout. |
| `GO_ENV` | empty | `production` disables the local `.env.local` overlay. Set it on every deployed instance. |
| `LOG_LEVEL_API` | `LOG_LEVEL` | Log level override for the HTTP API server. Reloaded on `SIGHUP`. |
| `LOG_LEVEL_WORKER` | `LOG_LEVEL` | Log level override for background workers (`reconcile`, `toml`, `poster`, `keepawake`). Reloaded on `SIGHUP`. |
| `LOG_LEVEL_INGEST` | `LOG_LEVEL` | Log level override for the event ingester (`ingest`). Reloaded on `SIGHUP`. |
| `KEEP_AWAKE_URL` | derived | `none` disables; otherwise `$RENDER_EXTERNAL_URL/healthz` on Render. |
| `REPORTER_INTERVAL` | `5s` | How often registry reporter events are polled on their own cursor, so a registration reaches `/v1/reporters` within about one ledger. |
| `INGEST_EVENT_TYPES` | empty (all) | Comma-separated event types to index. The rest stay in `raw_events` only; see "Indexing only some event types" in the README. |
| `HTTP_KEEPALIVE_TIMEOUT` | `90s` | How long an idle HTTP/2 connection to Horizon or Soroban RPC is kept open for reuse. |

Intervals use Go duration syntax (`10s`, `15m`, `6h`).

### Secrets backend

`SECRETS_PROVIDER` selects where the poster secret and the database password
come from. `env` (the default) reads `SUPPLY_POSTER_SECRET` and the password in
`DATABASE_URL`. `ssm` reads AWS Systems Manager Parameter Store parameters and
needs `AWS_REGION` plus the AWS SDK's usual credentials (environment, shared
config or instance role). `gcp` reads GCP Secret Manager with application
default credentials; `GOOGLE_CLOUD_PROJECT` is needed when
`*_SECRET_NAME` is a bare secret id rather than a `projects/…` resource.

`SUPPLY_POSTER_SECRET_NAME` and `DATABASE_PASSWORD_SECRET_NAME` name the
parameter or secret. Values are fetched once before the database connection is
opened, so a rotated secret takes effect on restart. Leave a name empty and
that credential keeps its environment variable, which lets one stay in env vars
while the other comes from the backend. Lookups are made with decryption on
for SSM (`SecureString`) and against the latest version for GCP; a missing or
empty secret stops startup with an error naming the variable and the key, never
the value.

Presets:

| `NETWORK` | RPC | Horizon | Passphrase |
| --- | --- | --- | --- |
| `testnet` | `https://soroban-testnet.stellar.org` | `https://horizon-testnet.stellar.org` | `Test SDF Network ; September 2015` |
| `mainnet` | none, set `STELLAR_RPC_URL` | `https://horizon.stellar.org` | `Public Global Stellar Network ; September 2015` |
| `standalone` | `http://localhost:8000/rpc` | `http://localhost:8000` | `Standalone Network ; February 2017` |

## Starting and stopping

Local, with embedded Postgres:

```bash
go run ./cmd/devdb &
cp .env.example .env && set -a && . ./.env && set +a
go run ./cmd/plimsoll-indexer
```

Containers: `docker compose up --build` (Postgres on host port 54329, indexer on
8080). Render: see `render.yaml`; set `SUPPLY_POSTER_SECRET` in the dashboard.

Pending schema migrations (`internal/store/migrations/`) are applied on start,
under an advisory lock, so deploying a new version needs no separate migration
step and several instances can start at once. `schema_migrations` records the
version each database is at. To see what a new version will change first, run its
binary with `migrate -dry-run`: it prints the pending migrations and their SQL
in a read-only transaction. It does not run them, so it cannot tell whether one
would fail on the data or how long it would take. Stop with `SIGINT` or `SIGTERM`: HTTP requests and
jobs in flight get up to `SHUTDOWN_TIMEOUT` (30s) to end. A supply post in
flight is cancelled rather than finished, so on an instance that posts follow
[Drain and restart the supply poster](runbook-poster-drain.md).

## Health checks

`GET /healthz` returns `200` with:

```json
{"status":"ok","ingested_to_ledger":0,"last_event_ledger":0,
 "last_event_at":"...","last_event_age_seconds":0}
```

- `503 {"code":"db_unavailable","message":"database is unavailable"}`: Postgres is unreachable.
- `503 {"code":"progress_unavailable","message":"ingest progress is unavailable"}`: the ingest cursor cannot be read.

Every `4xx` and `5xx` response, including the `404` and `405` the router writes
for an unknown path or method, has the same body:
`{"code":"…","message":"…"}` plus an optional `details` object. `code` is
machine-readable and stable; clients should match it instead of `message`. The
schema is `ErrorResponse` in `internal/api/openapi.yaml`.
- `ingested_to_ledger` advances on every scan, even when nothing is stored, so
  it is **not** evidence that ingestion works. Alert on `last_event_age_seconds`
  instead. The keep-alive workflow fails when it exceeds 28800 (8 hours), which
  is the repost interval plus slack. `last_event_age_seconds` is absent until
  the first event is stored.

`GET /healthz/db` checks only the Postgres connection, so it tells a database
problem from an ingest problem:

```json
{"status":"ok","latency_ms":0.412,
 "pool":{"max_connections":8,"open_connections":3,"in_use_connections":1,"idle_connections":2}}
```

It answers `503 db_unavailable` when the query fails or takes over 2 seconds,
with `latency_ms` and `pool` under `details`; the cause is in the logs.
`in_use_connections` equal to `max_connections` means the pool is exhausted.

With `INGEST_EVENT_TYPES` set, `last_event_age_seconds` on `/healthz` counts
only the selected types.

Other checks:

- `GET /v1/assets` shows each asset's latest supply snapshot and its age.
- `GET /v1/network` shows the contract ids and URLs the instance is using.
- Verify a snapshot end to end with
  `go run ./cmd/plimsoll-indexer verify --sac <SAC> --indexer http://localhost:8080`;
  it exits `0` on match and `1` on mismatch.

`GET /metrics` serves Prometheus gauges in the text exposition format. Today
that is the RPC drift pair: `plimsoll_rpc_last_seen_ledger{endpoint="…"}`, the
latest ledger each configured endpoint reported, and
`plimsoll_rpc_ledger_drift_ledgers`, the spread between the endpoints that
answered. Alert when the drift stays above `MAX_RPC_DRIFT_LEDGERS`: a lagging
endpoint serves stale events. Monitoring is otherwise `/healthz`, the API and
the logs.

## Logs to watch

Logs are JSON (`log/slog`). Key messages:

| Level | Message | Meaning and action |
| --- | --- | --- |
| error | `job failed` (`job`, `err`) | A tick failed; it will retry. Persistent failures need the `err` investigated. |
| error | `shutdown deadline reached with jobs still running` (`running_jobs`) | These jobs did not end within `SHUTDOWN_TIMEOUT`. If `poster` is listed, check for an [interrupted post](runbook-poster-drain.md#3-check-for-an-interrupted-post). |
| error | `horizons disagree about supply` | The two Horizons reported different totals for the same ledger. The post is refused. Do not override: find out which Horizon is wrong. |
| warn | `supply cross-check unavailable` | `HORIZON_CHECK_URL` is down. Posting continues unchecked. |
| warn | `supply not cross-checked: horizons are at different ledgers` | Ledger skew after a retry. Posting continues. Frequent occurrences mean the two Horizons lag each other. |
| warn | `rpc endpoints have drifted apart` (`drift_ledgers`, `newest_endpoint`, `oldest_endpoint`) | One RPC endpoint is more than `MAX_RPC_DRIFT_LEDGERS` behind another. Logged once per episode. Compare `plimsoll_rpc_last_seen_ledger` and remove or replace the endpoint that is behind. |
| info | `rpc endpoints agree again` | The spread fell back within `MAX_RPC_DRIFT_LEDGERS`; the episode is over. |
| warn | `rpc endpoint did not report its latest ledger` (`endpoint`, `err`) | One endpoint failed a `getLatestLedger` call. The drift figure covers the endpoints that answered. |
| warn | `ingest cursor is older than RPC retention...` | Ingestion was down longer than RPC's ~7 days. Events in the gap are gone from RPC; the reconciler repairs the latest state. |
| warn | `start ledger is outside RPC retention` | `START_LEDGER` is too old and was clamped. |
| warn | `rpc node is rate limiting; backing off` (`attempt`, `wait`) | The RPC node answered `429 Too Many Requests`. The request is retried after `Retry-After` when the node sends it, otherwise after a delay that doubles per attempt. Frequent entries mean the node's limit is too low for the ingest interval. |
| warn | `reporter report is stale` (`reporter`, `age`) | An active reporter's latest report date is older than `REPORTER_STALE_THRESHOLD`. |
| warn | `recovered a supply snapshot / reserve report from contract state...` | The reconciler filled a gap. Rows are marked `"source": "chain"` with no `tx_hash`. |
| info | `coverage below webhook threshold` (`webhook_id`, `sac`, `bps`, `min_bps`) | A registered alert fired. |
| warn | `webhook delivery failed` (`webhook_id`, `delivery_id`, `status`, `retry_at`) | Delivery will be retried with backoff, at most five attempts in total. |
| info | `supply posting disabled (no poster secret configured)` | Expected on read-only instances. |
| info | `secrets loaded` (`provider`) | Credentials were read from `ssm` or `gcp`. The values themselves are never logged. |
| info | `supply cross-check disabled (HORIZON_CHECK_URL not set)` | The poster signs on one Horizon's word. |
| info | `indexed reporter events` | The reporter watcher stored a registration or revocation. |
| info | `replay progress` / `replay complete` | A `replay` run advanced through its ledger range. |
| info | `issuer stellar.toml changed` | The issuer document hash changed; includes `old_hash` and `new_hash`. |
| error | `issuer stellar.toml change webhook delivery failed` | Delivery exhausted its retries and was saved to the DLQ. Inspect `GET /v1/webhooks/{id}/dlq` and retry with `POST /v1/webhooks/{id}/dlq/{delivery_id}/retry`. |

## Common procedures

**Enable posting.** The account must be registered as `SupplyPoster` in the
reporter registry and funded for fees. Set `SUPPLY_POSTER_SECRET`, or name a
backend secret in `SUPPLY_POSTER_SECRET_NAME`, restart, and look for `supply
posting enabled` with the poster address. An invalid seed stops startup with
`SUPPLY_POSTER_SECRET is not a valid secret seed`.

**Rotate the poster key.** Register the new account as `SupplyPoster`, set the
new secret, [drain and restart](runbook-poster-drain.md), confirm a post
succeeds, then revoke the old reporter.

**Rebuild a materialized view.** Ingestion refreshes `latest_coverage` after
every batch. If rows were changed outside ingestion (a manual fix, a restore),
rebuild it without waiting for the next batch:

```bash
curl -fsS -X POST -H "Authorization: Bearer $WEBHOOK_ADMIN_TOKEN" \
  "$API/v1/admin/materialized-views/latest_coverage/refresh?concurrently=true"
```

`concurrently=true` keeps the view readable during the rebuild. `GET
/v1/admin/materialized-views` lists the views and the last manual rebuild of
each; every rebuild is recorded in `materialized_view_refreshes`. A second
request for the same view while one runs answers `409`.

**Ingestion stalled** (`last_event_age_seconds` high):

1. Check `job failed` entries with `job=ingest`.
2. Check the RPC is reachable and `STELLAR_RPC_URL`, `COVERAGE_LEDGER_ID` and
   `REPORTER_REGISTRY_ID` match the deployment (`/v1/network`).
3. Confirm the poster is running, because a healthy poster is what raises new
   `supply_posted` events; a read-only instance can legitimately see none.

**Supply snapshot stale.** Posting needs `SUPPLY_POSTER_SECRET`, a funded
account and a ledger above the last snapshot (the poster never posts at or below
the last snapshot's ledger). Check `job failed` entries with `job=poster`.

**Replay a ledger range.** Re-ingest a window of ledgers without deleting
anything and without moving the ingest cursor:

```bash
plimsoll-indexer replay -from 5034380 -to 5035000
plimsoll-indexer replay -from 5034380 -to 5035000 -dry-run
```

Rows are keyed by event id, so running the same range twice produces the same
state; reporter changes only apply when they are not older than what is
stored. `-dry-run` needs no database and logs what would be upserted. Progress
is logged every 1 000 ledgers, and the command exits 2 on a bad range, 1 on an
RPC or database failure, and 0 on success.

**Breakdown returns 404 for an on-chain hash.** The poster saves each
breakdown before it posts it and serves it only once the post is confirmed: by
the successful transaction, by ingesting its `supply_posted` event, or by
reading the ledger's current snapshot back (the poster does this every tick).
A breakdown whose post never landed is deleted after 24 hours
(`DefaultBreakdownGrace`); the poster logs `deleted breakdowns whose post never
reached the chain`. A 404 for a hash that is on chain therefore means the
confirmation has not run yet (check `job failed` entries with `job=poster` and
`job=ingest`) or the breakdown was never stored by this database.

**After a decoder change.** Events the old decoder did not track are already
in `raw_events`. Deploy the new binary, then run
`plimsoll-indexer replay` against the same `DATABASE_URL` once: it prints how
many raw events it decoded. It is idempotent and can run while the indexer is
up.

**Move to another network.** Set `NETWORK` (and `STELLAR_RPC_URL` for mainnet),
the two contract ids and `START_LEDGER` for that deployment. Use a fresh
database: one database holds one network's history.

**Database restore or loss.** The schema recreates itself. Ingestion restarts
from `START_LEDGER` and is clamped to RPC retention; older events cannot be
recovered from RPC, but the reconciler restores the latest supply and report
state from the contracts. A backup that holds `raw_events` can rebuild the
typed tables with `plimsoll-indexer replay`. Breakdowns for old snapshots can be lost: they are
stored only in this database.

## Local network testing

An end-to-end test runs against `stellar/quickstart`; see "End-to-end test" in
[CONTRIBUTING.md](../CONTRIBUTING.md). To point a local instance at it, run
quickstart with `--local` and set `NETWORK=standalone`.
