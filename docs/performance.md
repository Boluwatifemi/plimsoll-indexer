# Performance tuning

For deployments that index many assets or reports, or serve heavy API traffic.
The defaults suit a few dozen assets; measure before changing them. Defaults and
formats of every variable are in the [operations runbook](runbook.md#configuration).

## Measure first

Set `METRICS_ENABLED=true` and scrape `GET /metrics`.

| Symptom | Metric | Go to |
| --- | --- | --- |
| Ingestion falls behind | `plimsoll_ingest_lag_ledgers` stays above a few ledgers | [Ingestion](#ingestion) |
| Pages are slow to store | `plimsoll_db_query_duration_seconds{operation="apply_events"}` | [Database](#database) |
| API is slow | `plimsoll_http_request_duration_seconds` by `path` | [API](#api) |
| Supply posts are late | `plimsoll_supply_post_last_age_seconds` by `asset_sac` | [Supply poster](#supply-poster) |

## What an ingested page costs

Ingestion reads up to 200 events per `getEvents` page and stores each page in
one transaction: several statements per event, then one rebuild of the
`latest_coverage` materialized view. The rebuild reads the whole report and
supply history, so a page gets slower as history grows.

`BenchmarkApplyFullPage` stores full pages of 200 reserve reports. On a 4-thread
2015 laptop (Intel i5-5300U) with Postgres on the same machine:

| Reports already stored | Time per page | Events per second |
| --- | --- | --- |
| 5,000 | 0.18 s | about 1,090 |
| 100,000 | 0.41 s | about 490 |
| 500,000 | 1.41 s | about 140 |

Compare the rows with each other rather than with your hardware, and measure
your own with:

```bash
go test ./internal/store -run '^$' -bench ApplyFullPage -benchtime 20x
```

A page that carries no events skips the rebuild.

## Ingestion

- **`INGEST_INTERVAL` (10s)** is the delay before new events are noticed, not a
  throughput limit: each run keeps reading pages until it has caught up. Lower
  it (minimum `1s`) for fresher data at the cost of more RPC calls. Raising it
  puts more events in each page, so the view is rebuilt less often.
- **`INGEST_WORKERS` (2)** is how many contracts are read at once. The indexer
  follows two, the coverage ledger and the reporter registry, so values above 2
  change nothing. Replicas sharing a database coordinate each cursor with a
  Postgres advisory lock, allowing separate contract streams to progress on
  different replicas without double-processing one cursor.
- **`REPORTER_INTERVAL` (5s)** polls the registry separately. Raise it if RPC
  rate limits are the bottleneck and reporter changes can wait.
- **`STELLAR_RPC_URL`** should be a dedicated endpoint near the indexer. Add
  others in `STELLAR_RPC_URLS`: ingestion fails over to them, it does not spread
  load across them. RPC keeps about seven days of events, so a lag that only
  grows ends in lost events.
- **Database backpressure.** Before requesting each event page, the ingester
  waits while every primary-pool connection is in use. This keeps RPC fetching
  paced by database capacity instead of buffering pages in memory; cancellation
  and shutdown interrupt the wait.
- **`RECONCILE_INTERVAL` (15m)** reads the supply and every tier's report of
  each asset from the contract, one call at a time. With hundreds of assets,
  raise it so a pass ends well before the next is due.

## Database

- **Keep it close.** Every event takes several round trips inside one
  transaction, so network latency is multiplied by hundreds on a full page. Run
  Postgres in the same region, on the private network.
- **Connections.** The pool holds the larger of 4 and the number of CPUs. API
  requests and jobs share it. If requests queue while Postgres is idle, raise it
  in the URL: `DATABASE_URL=postgres://…/plimsoll?pool_max_conns=20`. The total
  over all instances must stay below the server's `max_connections`.
- **Read replica.** Set `DATABASE_READ_REPLICA_URL` to move REST and GraphQL
  reads to a replica while writes and workers stay on primary. Reads do not
  fall back to primary, so the replica must be available and sufficiently
  caught up for the freshness your clients need.
- **`RETENTION_DAYS` (365)** is the most effective setting once history is
  large, because it bounds what each view rebuild reads. The nightly job deletes
  old supply snapshots, reserve reports and their breakdowns **permanently**;
  `0` keeps everything. It does not prune `raw_events`, so plan disk for that
  table.
- **Memory.** Give Postgres enough `shared_buffers` to hold `reserve_reports`,
  `supply_snapshots` and their indexes: the rebuild reads them after every page
  with events.

## API

- **Batch.** `POST /v1/assets/batch` returns up to 50 asset documents, and
  `POST /v1/assets/batch-covered` up to 50 coverage results, in one request.
  Use them instead of one request per asset.
- **Stream instead of polling.** `GET /v1/events` pushes new listings, supply
  posts and reports. One instance serves up to 128 subscribers.
- **Revalidate.** `/v1/assets/{sac}`, `/v1/network` and
  `/v1/breakdowns/{hash}` send an `ETag`. Answering `If-None-Match` with `304`
  saves bandwidth; the indexer still runs the queries.
- **Cache in front.** A reverse proxy that holds `GET` responses for a few
  seconds absorbs most read traffic, since the data changes at most once per
  ledger. Do not cache or buffer `/v1/events`, or cache requests that carry an
  `Authorization` header.
- **Compression** (zstd or gzip) is on for clients that accept it. If CPU is the
  limit, have the proxy compress and not forward `Accept-Encoding`.
- **`LOG_LEVEL=warn`** cuts log volume on busy instances.

## Supply poster

Each run handles assets one after another: a Horizon read and, when a post is
due, a transaction that is polled until it is in a ledger. Many assets due
together therefore queue for several seconds each.

- **`REPOST_AFTER` (6h)** decides how often an unchanged supply is posted again.
  Raising it lowers the number of transactions and their fees.
- **`POST_INTERVAL` (15m)** is how often supplies are checked.
- **`HORIZON_URL`** should be a dedicated Horizon: public ones rate-limit, and
  each refused read is retried with a delay.

## Webhooks

Coverage alerts go out every `WEBHOOK_INTERVAL` (1m), at most 20 per run, one
at a time. A receiver that answers slowly delays the others, so receivers
should reply at once and process later. Alerts to a failing receiver wait for
its retries and do not hold up other receivers.

## More than one instance

Every instance runs every job; there is no API-only mode. Adding instances
spreads API traffic but repeats the RPC, Horizon and database work, and:

- give `SUPPLY_POSTER_SECRET` to **one** instance only
  ([why](runbook-poster-drain.md));
- set `WEBHOOK_SIGNING_SECRET` on one instance only, or receivers can get the
  same coverage alert more than once;
- set `WEBHOOK_ENCRYPTION_KEY` to the same value on **every** instance: the one
  that notices a `stellar.toml` change is the one that sends it.

Scale up the one instance and its database, and put a cache in front, before
adding more.
