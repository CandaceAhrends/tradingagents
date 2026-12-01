# market-data-consumer

Phase 1 workers for the Massive ingester (`rust-massive-socket`).

The ingester routes every event by the first letter of `sym` into buckets and publishes
micro-batches to NATS on `{SUBJECT_PREFIX}.{bucket}`, for example `trades.raw.A-C` or
`trades.raw.OTHER`. The workers here read them through JetStream, with exactly one worker
process per bucket so each ticker's events are handled in order. In Phase 1 the workers only
measure throughput and lag. The calculations come in Phase 2, inside `process_events` in
`src/workers/worker.py`.

```
ingester (Rust) --core publish--> trades.raw.<bucket> --> stream TRADES --> consumer calc-<bucket> --> workers-worker --bucket <bucket>
                                                                                                      (one per bucket, run by workers-launch)
```

## Setup

Python 3.12+ and a nats-server with JetStream.

```bash
python3 -m venv .venv
.venv/bin/pip install -e '.[dev]'
```

NATS, either Docker or Homebrew:

```bash
docker compose up -d                      # nats:2.11 with -js -m 8222 and a volume
# or
brew install nats-server && nats-server -js -sd .nats-data -m 8222
curl localhost:8222/jsz                   # JSON = JetStream is up
```

### Settings

Every setting comes from a `.env` file: `--env PATH`, else `$ENV_FILE`, else `./.env`. Use the
same file as the ingester, so both sides build the same buckets. Add the keys from
`.env.example` to `rust-massive-socket/.env`, then pass `--env ../rust-massive-socket/.env`.

| Key | Used by | Meaning |
|---|---|---|
| `NATS_URL` | both | NATS server |
| `SUBJECT_PREFIX` | both | subjects are `{prefix}.{bucket}` |
| `BUCKET_SIZE` | both | letters per bucket (1-255), used when `BUCKET_MAP` is empty |
| `BUCKET_MAP` | both | optional, e.g. `A,B-C,D-F,...`; overrides `BUCKET_SIZE` |
| `STREAM_NAME` | workers | JetStream stream (`TRADES`) |
| `STREAM_MAX_AGE_HOURS` | workers | how long the stream keeps messages |
| `CONSUMER_PREFIX` | workers | consumers are `{prefix}-{bucket}` |
| `CONSUMER_MAX_ACK_PENDING` | workers | unacked messages a consumer may have out |
| `CONSUMER_ACK_WAIT_SEC` | workers | redeliver a message not acked in this time |
| `FETCH_BATCH`, `FETCH_TIMEOUT_MS` | workers | pull size and wait per fetch |
| `METRICS_INTERVAL_SEC` | workers | how often each worker reports |
| `RESTART_BACKOFF_SEC` | launcher | delays between restarts, e.g. `1,2,5,10,30` |
| `MAX_RESTARTS_PER_10MIN` | launcher | after this many restarts, give up on a bucket and alert |

Bucket parsing (`src/workers/buckets.py`) follows the ingester's Rust rules exactly. It was
checked side by side against the Rust binary on 23 maps and sizes, and `tests/test_buckets.py`
covers the same cases.

## Running

The workers own the JetStream setup, and the ingester only publishes. Start the workers first so
the stream exists before the first batch arrives. A core publish to a subject with no stream is
dropped.

```bash
.venv/bin/workers-launch --env ../rust-massive-socket/.env      # sets up JetStream, then one worker per bucket
cd ../rust-massive-socket && ./target/release/ingester          # then the ingester
```

| Command | What it does |
|---|---|
| `workers-setup [--env P] [--prune]` | Creates or updates the stream and one durable pull consumer per bucket, then prints created / updated / unchanged / orphaned / pruned. Safe to rerun. An existing consumer keeps its position. |
| `workers-launch [--env P] [--prune] [--only A-C,S-U] [--force] [--status-sec 30]` | Runs `workers-setup`, then one `workers-worker` per bucket. Restarts crashed workers with backoff. Logs a status table every 30 s. Ctrl-C stops every worker cleanly. |
| `workers-worker --bucket A-C [--env P]` | Consumes one bucket. It never creates consumers. Exit codes: 2 for bad settings or an unknown bucket, 3 for a missing consumer. |
| `python tools/fake_publisher.py [--rate 50000] [--batch 500] [--symbols 3000] [--duration S] [--ev T\|A]` | Stands in for the ingester. Sends the same format, routing and core publishes. `--ev A` sends per-second aggregates like the live feed. |
| `python tools/bucket_report.py [--minutes 2] [--target 40000]` | Listens to the worker metrics, prints per-bucket load and lag, and suggests a `BUCKET_MAP`. |

### What gets published

- **`metrics.worker.{bucket}`:** every `METRICS_INTERVAL_SEC`, each worker sends `bucket, pid,
  msgs_per_sec, events_per_sec, pending, latency_ms_p50, latency_ms_p99, symbols_seen,
  uptime_sec, bad_msgs, msgs, events, ts, letters_per_sec`. Latency is now minus the event's `t`
  (trades), or `e` (the end of an aggregate bar) when there is no `t`. It is computed over the
  last 10,000 events.
- **`alerts.worker.{bucket}`:** the launcher sends this when it gives up on a bucket, either
  after too many restarts or on exit code 2.

### Guarantees

- **One worker per bucket.** The launcher never starts two children for a bucket. Before a
  start, if the consumer has a pull request waiting and none of its own children runs that
  bucket, it assumes another worker is attached elsewhere and skips the bucket unless you pass
  `--force`. That check is best effort: it only sees another worker while that worker has a
  fetch waiting.
- **No gaps after a crash.** A message is acked only after `process_events` returns. A worker
  that dies resumes from the durable consumer's position, and anything it fetched but didn't
  ack is redelivered after `CONSUMER_ACK_WAIT_SEC`.
- **Bad data never stops a worker.** A message that isn't a JSON array is logged (at most once
  every 10 s), counted in `bad_msgs` and acked.

## Changing the bucket map

Change it outside market hours only, because events in flight could otherwise be routed under
the old map while being read under the new one.

1. Stop the ingester, then stop `workers-launch` with Ctrl-C.
2. Edit `BUCKET_MAP` (or `BUCKET_SIZE`) in the shared `.env`.
3. Run `workers-setup --env <that .env> --prune`. This creates the new consumers and deletes the
   old ones. Without `--prune` the old consumers are only listed as orphans.
4. Start `workers-launch`, then the ingester.

`tools/bucket_report.py` suggests a map. It reads each worker's per-first-letter rates, takes
every letter's peak, and packs the letters A to Z into contiguous buckets that stay under
`--target`. That splits heavy buckets and merges light neighbours in one pass. A single letter
above the target is flagged, because routing by first letter can't split it further.

## Measured capacity

Measured on an Apple M3 Max (16 cores, 48 GB) running Python 3.13 and nats-server 2.15.3, with
the publisher, NATS and the workers all on the same machine. The workers are the Phase 1 stub,
which parses, counts and acks. Phase 2's calculations will lower these numbers.

**One worker on its own** (draining a backlog with `METRICS_INTERVAL_SEC=1`):

| Message size | Events/s | Messages/s |
|---|---|---|
| ~216 events per message | ~1,190,000 | ~5,500 |
| 5 events per message | ~120,000 | ~25,000 |

A worker tops out at roughly 1.2M events/s or 25k messages/s, whichever comes first. With small
batches the per-message cost is the limit.

**10 workers (`BUCKET_SIZE=3`) under `fake_publisher.py`** (batches of up to 500, 5 ms flush):

| Load | Per bucket | Pending | p99 latency | Result |
|---|---|---|---|---|
| 50k events/s | 3.4k-7.9k ev/s | 0 | 3-5 ms | fine |
| 300k events/s for 2 min | 21k-42k ev/s | 0 (max) | 12-14 ms | fine; the report flagged A-C, M-O and S-U as peaking just over 40k |
| 211k messages/s (1 event each) for 1 min | ~6.5k msg/s per worker | up to 1.37M | 29-46 s | every bucket fell behind and was flagged; the backlog drained in about 90 s afterwards |

The last row is an overload test. With 1-event batches, the publisher, NATS and 10 workers share
one machine, and each worker gets about a quarter of its solo speed. The real ingester batches
far better than that.

At 300k events/s with `--target 40000`, the report suggested
`BUCKET_MAP=A-B,C-F,G-J,K-M,N-P,Q-S,T-V,W-Y,Z`, which keeps each bucket's planned peak under 40k.
On this machine no bucket was near its limit at that rate, so the current `BUCKET_SIZE=3` map is
fine.

For comparison, the live ingester on the delayed `A.*` aggregate feed sent about 190 messages/s
in total (around 5 events each) during market hours, far below any of these limits.

## Tests

```bash
.venv/bin/pytest
```

78 tests. The JetStream and worker end-to-end tests need a nats-server at `$TEST_NATS_URL`
(default `nats://127.0.0.1:4222`) and are skipped when none answers. They use their own
temporary streams and never touch `TRADES`.

## Feed notes

- The ingester subscribes to `A.*` (per-second aggregates) by default. The Massive plan in use
  answers `T.*` (trades) with "not authorized".
- Massive symbols are uppercase. As in the ingester, a symbol whose first character isn't `A`
  to `Z` (including lowercase) goes to `OTHER`.
