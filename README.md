# Market-data broker benchmark

How do durable message brokers cope with a real market? This benchmark replays **18 minutes of
Binance USD-M futures around the 10 October 2025 liquidation cascade** — quotes, L2 order-book
updates and trades for the 50 most traded symbols, all at once, one topic per channel — against
eight brokers, each running as a 3-node cluster that acknowledges a message once 2 nodes hold it,
and QuestDB, the tick database, as a single node (its open-source edition has no replication).
It measures what a trading system feels: the time from the moment the exchange would have sent a
message to the moment a subscriber has it.

<!-- RESULTS -->

## What is replayed

The message stream is synthesised from a profile calibrated on public data (no exchange data
ships with the repository):

| | Rate in the replay | Size | Calibrated on |
|---|---|---|---|
| **Trades** (`@trade`) | 3.8k–20k/s; bursts of fills from one taker order at the same millisecond | ~125 B | per-minute trade counts and price paths of each symbol (Binance klines), fills and sizes from the raw trades |
| **Quotes** (`@bookTicker`, real-time best bid/offer) | 2.3 per trade: 9k–46k/s | ~135 B | Binance bookTicker files |
| **L2** (`@depth` diffs) | ~19/s per symbol, ~960/s | 0.3–9 KB (about 50 levels) | Tardis.dev incremental L2 samples |
| **All** | 35k/s on average, 67k/s in the busiest minute, 210k/s in the busiest 100 ms | 7 MB/s on average | |

Activity is bursty and the bursts are correlated across symbols, as in the data: a lognormal
burst factor per 100 ms with a market-wide component (fitted to the raw trades). The window
opens quietly and the cascade starts 10 minutes in, tripling the message rate within a minute.

![Message rate over the replay](docs/img/replay-1x-rate.svg)

[`docs/METHODOLOGY.md`](docs/METHODOLOGY.md) has the model, the topology, every system's
configuration, how the client keeps out of the way, and the limitations.

## The systems

Every broker replicates each message to 3 nodes, acknowledges once 2 hold it, and does not
fsync before acknowledging (durability rests on replication, as Kafka's defaults do). All
containers of a system share the same 3 CPU cores; the benchmark client has its own core.

| System | Version | Replication as configured | Go client |
|---|---|---|---|
| Precog | `ghcr.io/aperiodic-io/precog` (pinned) | leaderless, acked on 2 of 3, fsync within 100 ms | precog-client/go |
| Apache Kafka | 4.2.0 (KRaft) | RF 3, `acks=all`, `min.insync.replicas=2` | franz-go |
| Redpanda | 25.3.1 | Raft RF 3, `write_caching_default=true` | franz-go |
| NATS JetStream | 2.12 | R3 streams | nats.go |
| Apache Pulsar | 4.2.4 | ensemble 3 / write quorum 3 / ack quorum 2, journal fsync off | pulsar-client-go |
| RabbitMQ Streams | 4.2 | 3 replicas, majority confirms | rabbitmq-stream-go-client |
| Apache Iggy | 0.10.0 | VSR, RF 3, durability `replicated` | iggy Go SDK |
| Valkey Streams | 9.0 | primary + 2 replicas, `WAIT 1` per batch, AOF every second | valkey-go |
| QuestDB | 10.2.0 | **one node, one copy** (replication is Enterprise-only); WAL, no fsync. Not a broker: subscribers poll with SQL | go-questdb-client (ILP/HTTP), pgx |

Why these, and why not RocketMQ, Solace, Aeron, AutoMQ, WarpStream and others:
[`docs/ALTERNATIVES.md`](docs/ALTERNATIVES.md).

## Run it

Needs Linux, Docker with Compose, 4 vCPUs and 15 GB of memory, and Go 1.26+ (or Docker, to build
in a container). About 20 minutes per system.

```bash
scripts/run.sh precog
```

```bash
scripts/run-all.sh replay-1x
```

`scripts/run.sh <system> [flags]` starts the system's cluster (`systems/<system>/compose.yaml`),
runs the benchmark next to it and writes `results/<label>.json`; `run-all.sh` runs every system
and writes the tables and charts. Useful flags: `-minutes 3 -warmup 1` for a quick run,
`-offset 11` to start at the cascade, `-scale 2` to double every rate, `-opt key=value` for a
driver option (for example `-opt linger=5ms`).

To see the generated feed without a broker:

```bash
go run ./cmd/mdgen -samples 2
```

To rebuild the profile from the public data, or calibrate another day or venue:

```bash
python3 calibrate/calibrate.py --day 2025-10-10 --window 21:05 --minutes 15
```

## Layout

| Path | What |
|---|---|
| `calibrate/calibrate.py` | builds a profile from Binance Vision and Tardis.dev public data |
| `profiles/` | the calibrated profile the replay uses |
| `internal/gen` | the market-data generator |
| `internal/bench` | pacing, measurement, results |
| `internal/drivers` | one file per broker |
| `cmd/mdbench`, `cmd/mdgen` | the benchmark, and the generator on its own |
| `systems/<system>` | each cluster's Docker Compose file and config |
| `scripts/` | run, sample resources, report |
| `results/` | every run's full result (per-second timeline, per-minute percentiles, resources) |

## Licence

Apache-2.0. The brokers keep their own licences.
