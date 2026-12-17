# Drain and restart the supply poster

Use this before a planned restart, deploy or key rotation of an instance that
posts supply, especially while it is busy: many listed assets, a slow RPC, or
surge pricing. For everything else about running the indexer, see the
[operations runbook](runbook.md).

## What you need to know first

**SIGTERM does not finish a post.** It cancels the poster's work at once. If a
transaction was already sent, it can still land, for up to two minutes, with
nobody waiting for the result. Nothing is logged about it. So drain *before*
you send the signal: wait until no post is in flight.

**An interrupted post is safe, only wasteful.** The breakdown is saved before
the transaction is sent, and the next start reads the ledger's current snapshot
back and confirms it. At worst you pay for a second post. The contract rejects a
snapshot that is not newer than the last one.

**Run one poster at a time.** Nothing in the process stops two instances with a
secret from posting together. They share one account, so they race for the same
sequence number and pay for duplicate or failed transactions.

**A short pause is invisible.** The poster reposts an unchanged supply only
every `REPOST_AFTER` (6h). Readers notice when a snapshot gets older than the
`max_age` they pass to `is_covered`, so keep the pause well under the smallest
`max_age` your integrators use, minus `REPOST_AFTER`.

### How long a tick takes

The poster runs once at start and then every `POST_INTERVAL` (15m), one asset
after another. Most assets need no post and take a few reads. One that does
need a post takes about 10 seconds, and in the worst case:

| Step | Up to |
| --- | --- |
| Wait for the RPC to reach Horizon's ledger | 6s |
| Resend while the RPC answers `TRY_AGAIN_LATER` | 30s |
| Wait for the transaction to be included | 62s |

A tick with many assets to post can therefore run for several minutes.

## Before you start

Set these for the commands below:

```bash
export INDEXER=http://localhost:8080
export DATABASE_URL='postgres://…'
export SAC=C…            # any asset this instance posts for
```

`METRICS_ENABLED=true` on the running instance makes step 1 much easier. If it
is off, use the SQL alternative; do not restart just to turn it on.

## 1. Wait until no post is in flight

```bash
curl -s "$INDEXER/metrics" | grep '^plimsoll_supply_posts_'
```

The poster is between posts when
`attempted_total = succeeded_total + failed_total`. That is also true for a
moment between two assets of the same tick, so run it three times, 10 seconds
apart. Go on when the numbers match **and** have stopped moving.

Without metrics, look for recent posts that are not confirmed yet:

```bash
psql "$DATABASE_URL" -c "
  SELECT sac, hash, created_at FROM breakdowns
  WHERE confirmed_at IS NULL AND created_at > now() - interval '3 minutes'
  ORDER BY created_at DESC"
```

No rows, twice, 10 seconds apart, means no post is in flight.

The best moment is right after a burst of `posted supply` log lines: the next
tick is then almost a full `POST_INTERVAL` away.

**If it never goes quiet**, look for `job failed` with `job=poster`. A post that
keeps failing is retried every tick, and each failure settles the counters, so
you can still stop between ticks.

## 2. Stop the instance

Send `SIGTERM` and allow more time than `SHUTDOWN_TIMEOUT` (30s) before the
platform kills the process:

| Where | Command |
| --- | --- |
| Process | `kill -TERM <pid>` |
| Docker Compose | `docker compose stop -t 45 indexer` (the default of 10s is too short) |
| systemd | `systemctl stop plimsoll-indexer`, with `TimeoutStopSec=45` in the unit |
| Kubernetes | `kubectl scale deployment/plimsoll-indexer --replicas=0`, with `terminationGracePeriodSeconds: 45` |
| Render | Suspend the service in the dashboard |

A clean stop exits with status 0, usually within a few seconds.
`shutdown deadline reached with jobs still running` names the jobs that were cut
off. If `poster` is among them, treat the post as interrupted in step 3.

Do not use a rolling update for a poster. It starts the new instance before the
old one stops, and a poster posts as soon as it starts. On Kubernetes set
`strategy: { type: Recreate }`.

## 3. Check for an interrupted post

```bash
psql "$DATABASE_URL" -c "
  SELECT sac, hash, created_at FROM breakdowns
  WHERE confirmed_at IS NULL AND created_at > now() - interval '10 minutes'
  ORDER BY created_at DESC"
```

- **No rows:** go to step 4.
- **Rows:** a post was cut off or had failed. **Wait two minutes** from the
  newest `created_at`. Transactions are only valid for 120 seconds, so after
  that the post has either landed or never will. Starting sooner can pay for the
  same post twice.

Leave the rows alone. The poster confirms the ones that landed and deletes the
rest after 24 hours.

## 4. Start it again

Start the instance the way it normally runs: `docker compose up -d indexer`,
`systemctl start plimsoll-indexer`, `--replicas=1`, or Resume on Render.

Migrations run on start. The API starts listening after the first ingest and
reconcile, and the first poster tick runs at about the same time.

## 5. Verify

1. The log shows `supply posting enabled` with the expected `poster` address.
   `supply posting disabled` means the secret did not reach the process.
2. Health is `ok`, and `ingested_to_ledger` grows between two calls:

   ```bash
   curl -s "$INDEXER/healthz"
   ```

3. There is no `job failed` with `job=poster` after the first tick.
4. The snapshot on chain matches what this instance serves. This exits `0` on a
   match and `1` on a mismatch:

   ```bash
   plimsoll-indexer verify --sac "$SAC" --indexer "$INDEXER"
   ```

   In the container image the binary is `/plimsoll-indexer`, for example
   `docker compose exec indexer /plimsoll-indexer verify --sac "$SAC"`.

No `posted supply` line is normal if supply has not changed and the last
snapshot is younger than `REPOST_AFTER`.

## Pause posting but keep the API up

Drain (step 1), then restart with both `SUPPLY_POSTER_SECRET` and
`SUPPLY_POSTER_SECRET_NAME` (or `SUPPLY_POSTER_SECRET_FILE`) empty. The instance
ingests and serves the API read-only and logs `supply posting disabled`. Restore
the secret and restart to resume.

Use this when the Horizon or RPC you post from is suspect, or while you move the
poster to another instance: make the old one read-only, finish step 3, then give
the new one the secret.

## If something goes wrong

| You see | Meaning | Do |
| --- | --- | --- |
| `job failed`, `Error(Contract, #8)` (`StaleLedger`) | The snapshot is not newer than the one on chain, typically because an interrupted post landed or a second poster is running | Nothing if it happens once. If it repeats, find the second poster |
| `job failed`, `send post_supply: status ERROR` and a base64 result | The network refused the transaction. After an interrupted post or with a second poster it is usually a used sequence number (`txBadSeq`) | As above; the next tick reads the sequence again. If it repeats, decode it with `stellar xdr decode --type TransactionResult` |
| `job failed`, `TRY_AGAIN_LATER after 3 attempts` | The RPC's queue is full | Nothing; it retries next tick. If it lasts, point `STELLAR_RPC_URL` at another RPC. `INCLUSION_FEE` and `MAX_FEE_STROOPS` are read but not applied to posts yet |
| `job failed`, `poll <hash>` | Sent, but no result within the limit | Look the hash up on an explorer. The next tick confirms it if it landed |
| `404` for a breakdown whose hash is on chain | The post landed but has not been confirmed yet | Wait for one poster tick or the next ingest |
| The process was killed (`SIGKILL`, out of memory) | Same as an interrupted post | Start at step 3 |
