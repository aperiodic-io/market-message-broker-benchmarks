# Alternatives considered

Market research behind the choice of systems, as of late 2026. The test bed is one 4-vCPU,
15 GB Linux VM running Docker, so a candidate needs a free, self-hostable image and a usable Go
client. Every candidate whose free edition can replicate runs as a 3-node cluster that acknowledges a
write once 2 of the 3 nodes hold it; QuestDB, whose open-source edition cannot, runs as one
node with the same total resources.

## Benchmarked

| System | Version / image | Licence | Replication used here | Go client | Why it is here |
|---|---|---|---|---|---|
| **Precog** | `ghcr.io/aperiodic-io/precog` (pinned digest) | broker source not public; Apache-2.0 SDK | leaderless, acked on 2 of 3, write caching (fsync ≤ 100 ms) | `github.com/aperiodic-io/precog-client/go` | the system under study |
| **Apache Kafka** | `apache/kafka:4.2.0` (KRaft) | Apache-2.0 | RF 3, `acks=all`, `min.insync.replicas=2`, page cache | `github.com/twmb/franz-go` | the default choice for market-data pipelines |
| **Redpanda** | `redpandadata/redpanda:v25.3.1` | BSL | Raft RF 3 (majority ack), `write_caching_default=true` | franz-go (Kafka API) | Kafka API in C++, thread per core, marketed to trading firms |
| **NATS JetStream** | `nats:2.12-alpine` | Apache-2.0 | R3 streams (Raft quorum), periodic sync | `github.com/nats-io/nats.go/jetstream` | light, low latency, common for internal market-data buses |
| **Apache Pulsar** | `apachepulsar/pulsar:4.2.4` | Apache-2.0 | BookKeeper ensemble 3, write quorum 3, **ack quorum 2**, journal fsync off | `github.com/apache/pulsar-client-go` | the only mainstream broker with an explicit 2-of-3 ack quorum; used for payments and billing in finance |
| **RabbitMQ Streams** | `rabbitmq:4.2-management` | MPL-2.0 | stream replicated on 3 nodes, confirmed by a majority, no fsync | `github.com/rabbitmq/rabbitmq-stream-go-client` | huge installed base in banks and fintech; streams are its log |
| **Apache Iggy** | `apache/iggy:0.10.0` | Apache-2.0 | VSR cluster, RF 3, durability `replicated` (quorum commit) | `github.com/apache/iggy/foreign/go` | Rust, io_uring, thread per core, built for trading-style latency. Replication is new (0.9, Sep 2026) |
| **QuestDB** | `questdb/questdb:10.2.0` | Apache-2.0 | **one node, one copy**: replication is QuestDB Enterprise only. WAL tables, commit without fsync | ILP over HTTP (`github.com/questdb/go-questdb-client/v4`) to write, SQL over PostgreSQL wire (`pgx`) to read | the time-series database many trading firms keep ticks in; not a broker (subscribers poll with SQL), but often where a tick feed lands and is read from |
| **Solace PubSub+ Standard** | `solace/solace-pubsub-standard:10.26.0.9280` | proprietary, free edition | HA group: primary + backup (both spool, a guaranteed message is acked once both have it) + monitor | `solace.dev/go/messaging` (CGo) | the capital-markets incumbent for market-data distribution. **The free edition caps ingress at 10,000 msg/s**, below this replay's rates, so it runs in the 0.1× scenario |
| **Aeron + Aeron Archive** | Aeron 1.44.1 (`aeron-all` on a Corretto 21 JRE) | Apache-2.0 | aeron-0 records; aeron-1 and aeron-2 replicate its recordings live, asynchronously; acked once recorded on aeron-0 (one copy) | `github.com/lirm/aeron-go` (community; 1.44.1 is the newest media driver it accepts) | the low-latency messaging library behind several exchanges (Coinbase Derivatives and International) and many banks; Archive is its durable record and replay |
| **Valkey Streams** | `valkey/valkey:9.0` | BSD-3 | primary + 2 replicas, `WAIT 1` per batch (2 copies in memory), AOF fsync every second | `github.com/valkey-io/valkey-go` | the Redis Streams pattern many crypto and quant shops use for fan-out; a latency floor |

## Assessed and left out

| System | Why not |
|---|---|
| **Apache RocketMQ** (5.5) | Synchronous replication in controller or DLedger mode is possible, and it is big in Chinese finance. The Go client is the weak point: the v5 client needs a separate gRPC proxy and batches little, and the legacy client is barely maintained. A good candidate for a later round. |
| **AutoMQ**, **Bufstream**, **WarpStream**, **Tansu** | "Diskless" Kafka-compatible systems: storage on S3 (and Postgres or etcd for some). On one VM with MinIO the numbers would say little about them, the default S3 write-ahead log adds hundreds of milliseconds, and WarpStream needs a SaaS control plane. |
| **Aeron Cluster** | Aeron's replicated state machine (Raft), for building matching engines and the like rather than distributing a feed; the Go client has no Cluster support. Aeron with Archive is benchmarked instead. |
| **Chronicle Queue** | Java, one host in the free edition; replication is Enterprise-only. |
| **KX kdb+ tickerplant** | The finance incumbent for tick capture; no replication in the tickerplant, q/IPC only, and the licence restricts publishing benchmarks. |
| **Fluvio**, **Memphis**, **Dragonfly**, **ZeroMQ** | Stale or unofficial Go client (Fluvio), discontinued (Memphis), no quorum acks (Dragonfly), no persistence (ZeroMQ). |
| **Google Pub/Sub, Amazon Kinesis, Confluent Cloud** | Not self-hostable; emulators do not perform like the services. |

## Existing benchmarks, and the gap this one fills

- **OpenMessaging Benchmark** (https://github.com/openmessaging/benchmark): the common harness, with drivers for Kafka, Pulsar,
  RabbitMQ, RocketMQ, NATS and Redis. Workloads are fixed-size messages (typically 1 KB) at a fixed rate on a few topics.
  Its original consumer was subject to coordinated omission; Redpanda's fork fixes it.
- **Confluent, "Benchmarking Apache Kafka, Apache Pulsar, and RabbitMQ"** (2020), **Redpanda vs Kafka** (2022) and its
  re-examination by Jack Vanlightly (2023), **StreamNative's Pulsar vs Kafka** (2022): all OMB, 1 KB messages, on large
  cloud instances.
- **STAC-M2** (market-data distribution) and **STAC-M3** (tick databases): finance-specific and audited, but the full reports
  are for members only.

None of these replays a market. Market data is small messages (100–300 B, with L2 updates of a few KB) for many symbols,
three channels at once, in bursts that are correlated across symbols (a liquidation cascade hits every book at once), with a
per-symbol ordering requirement. This benchmark replays exactly that, calibrated on public exchange data, on constrained
hardware.

## Public market data for calibration

| Source | What is free | Used here |
|---|---|---|
| Binance Vision (`https://data.binance.vision`) | trades, aggTrades, klines for spot and futures, every day; USD-M futures `bookTicker` (real-time best bid/offer) up to early 2024 | 1-minute klines of 50 symbols (rates and price path), raw trades of 4 symbols (bursts, fill clustering, sizes), bookTicker of 4 symbols (BBO updates per trade) |
| Tardis.dev free samples (`https://datasets.tardis.dev/v1/<exchange>/<type>/<YYYY/MM/DD>/<SYMBOL>.csv.gz`, first day of each month) | `trades`, `quotes`, `incremental_book_L2`, book snapshots for every exchange | `incremental_book_L2` of BTC and ETH: L2 message cadence, levels per message, distance from the touch, deletes |
| NASDAQ TotalView-ITCH samples, IEX DEEP/TOPS pcaps, LOBSTER samples | US equities order-book messages | not used (crypto trades 24/7 and its free data is richer); a natural second profile |
| Databento | $125 of credits for new users | not used |
