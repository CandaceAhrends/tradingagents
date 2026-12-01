Runs the massive web socket and sends the top 50 by volume to redis.

Massive Real-Time Market ScannerThis service is a high-performance Rust ingest engine that streams real-time equity data from the Massive WebSocket API.

It filters out noise (ETFs, OTCs, low-priced stocks), ranks active equities by daily volume, and publishes a live leaderboard of the top N highly-liquid stocks to a Redis Stream every second.

It is optimized to serve as the low-latency data ingestion layer for downstream Python and PostgreSQL backtesting and trading systems.Core ArchitecturePre-flight & Seeding:Downloads a list of all active ETFs, ETNs, and trusts from the Massive REST API to exclude them from the feed.Fetches a full-market snapshot to pre-seed the internal tracking map, ensuring the first Redis publish contains complete data.PostgreSQL Sync: Identifies the most recent valid trading day and persists its closing prices into a PostgreSQL prev_close table.WebSocket

Ingestion: Establishes a TLS-encrypted WebSocket connection to wss://[delayed.massive.com/stocks](https://delayed.massive.com/stocks), authenticates, and subscribes to all 1-second aggregate bars (A.\*).Filtering & Ranking: Drops OTC stocks, ETFs, and stocks priced below a configurable minimum. Maintains an in-memory map (FxHashMap) of the latest FastBar for every valid ticker.Redis Streaming: Once per second, sorts tracked tickers by cumulative daily volume.

The top N (default 50) are serialized to JSON and pushed to a capped Redis Stream (XADD).

Performance OptimizationsHardware Pinning: Uses core_affinity to hard-pin the main execution thread to CPU core 0 (on supported Linux/Unix systems), minimizing CPU cache misses and OS context-switching overhead.Single-Threaded Tokio: Uses Tokio's new_current_thread runtime to eliminate the overhead of multi-threaded work-stealing, keeping all WebSocket I/O and memory access on the pinned core.Vectorized Parsing: Leverages simd_json for SIMD-accelerated JSON parsing of incoming market data.Environment ConfigurationVariableDescriptionDefaultMASSIVE_API_KEY(Required) API authentication tokenNoneTOP_NNumber of volume leaders to publish per second50MIN_CLOSEMinimum closing price required to track a stock5.0DB_HOST / DB_USER / DB_NAMEPostgreSQL connection credentialslocalhost, Required, RequiredREDIS_URLRedis instance connection stringredis://127.0.0.1:6379REDIS_STREAMRedis Stream key to publish the top N payloadtop50:streamRUN_SECONDSOptional timeout to gracefully shutdown the scanner

##RUN
cargo run --release

test script:
import redis
import json

# Connect to Redis (adjust host/port if using Docker or a remote server)

r = redis.Redis(host='127.0.0.1', port=6379, decode_responses=True)
stream_name = 'top50:stream'
last_id = '$' # Start reading from the end of the stream

print(f"Listening for new entries on {stream_name}...")

while True: # Block for up to 1000ms waiting for a new entry
streams = r.xread({stream_name: last_id}, block=1000)

    for stream, messages in streams:
        for message_id, message_data in messages:
            last_id = message_id

            # Extract fields written by the Rust app
            ts = message_data.get('ts', 'N/A')
            prev_date = message_data.get('prev_date', 'N/A')

            # Parse the JSON string back into a Python list of dictionaries
            rows = json.loads(message_data.get('data', '[]'))

            print(f"\n[{message_id}] Market Time: {ts} | Prev Date: {prev_date} | Total Tracked: {len(rows)}")

            # Print just the top 3 to keep the console output clean
            for row in rows[:3]:
                print(f"  #{row['rank']} {row['sym']:<5} | Close: {row['close']:<7} | Day Vol: {row['day_volume']}")

claud:inst DO NOT REMOVE
How your pipeline maps onto it
ingester ──publish──► trades.raw.{bucket}
                         │
          stream TRADES (trades.raw.>, max_age 1d, file storage)
            ├─ durable consumer "calc-A-C"  filter trades.raw.A-C ─► worker A-C
            ├─ durable consumer "calc-S"    filter trades.raw.S   ─► worker S
            ├─ consumer "scanner-all"       filter trades.raw.>   ─► full-tape scanner
            └─ ephemeral consumer, start time 09:30 ─► replay/backtest
core subjects: stats.{SYM}, movers ─► gateways ─► 1000s of UI clients (no storage needed)

One detail about your ingester: it uses a core publish. A stream on trades.raw.> still stores those messages, but the ingester doesn’t wait for a storage confirmation, which is the fastest way to publish. If you need a guarantee that every batch was stored, switch to jetstream.publish() and wait on the acks in batches. That’s slightly slower but still fast.

Why it fits better than Redis or Kafka here
What you need	NATS + JetStream	Redis	Kafka / Redpanda
Choose all trades or some per consumer	Subject wildcards, filtered consumers	Pub/Sub patterns are lossy; Streams need you to read whole partitions	Read whole partitions, filter on the client
Workers share load and a scanner gets a full copy	Queue groups / multiple consumers on one stream	Streams consumer groups (works)	Consumer groups (works)
Replay / warm-up	Yes, by time or sequence	Streams up to MAXLEN, memory-bound	Yes, strongest of the three
Thousands of live connections	Built for it (clustering, leaf nodes, native websocket)	Each subscriber is a connection on a single-threaded server	Not designed for browser/end-client fan-out
Latency	Microseconds (core), low ms (JetStream)	Microseconds	Typically ms, tuned for batching
Running it	One small Go binary	Easy, but memory-bound and mostly single-core	Brokers plus tuning; Redpanda is simpler, still heavier
Changing the bucket layout	Change the subject or filter	Re-create streams	Partition count is hard to change later

In short, Redis can do the worker part with Streams, but it keeps everything in memory, mostly runs on one core, and Pub/Sub drops messages under load. It’s fine at small scale but strains on a full tape plus thousands of subscribers. Kafka is the best storage log, but it’s built for throughput rather than low latency. It filters by partition, not by subject, and it isn’t meant to fan out to thousands of end clients. You’d still need something like NATS in front for that. NATS handles fast core messaging, a stored log with replay, subject filtering and wide fan-out in one system, and that combination is what your design needs.

Where NATS is weaker
Long-term storage: for weeks or months of tape, or analytics, Kafka plus Parquet or a database is better. For you, archive bars and trades to Postgres/Timescale or Parquet, and keep JetStream retention short (a day or a few days).
JetStream is slower than core NATS. Put the full tape on JetStream only if you need replay. Otherwise use core subjects for live fan-out and keep JetStream for bars and the tape you want to replay.
Smaller ecosystem: there are fewer ready-made connectors than Kafka has (Debezium, Kafka Connect). You’ll write small Python or Rust bridges yourself.
Ordering: order holds within a subject for one consumer. That matches your rule of one active worker per bucket. Don’t put several workers on one bucket’s consumer, or a ticker’s trades get split between them.