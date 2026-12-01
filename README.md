# Market-data broker benchmark

How do durable message brokers cope with a real market? This benchmark replays **18 minutes of
Binance USD-M futures around the 10 October 2025 liquidation cascade** — quotes, L2 order-book
updates and trades for the 50 most traded symbols, all at once, one topic per channel — against
eight brokers, each running as a 3-node cluster that acknowledges a message once 2 nodes hold it,
and QuestDB, the tick database, as a single node (its open-source edition has no replication).
Solace PubSub+, whose free edition is capped at 10,000 msg/s, runs the same replay at a tenth of
the rate.
It measures what a trading system feels: the time from the moment the exchange would have sent a
message to the moment a subscriber has it.

## Results

One 4-vCPU VM; each system's containers share 3 cores and the benchmark client has the fourth.
15 measured minutes after 3 minutes of warm-up: 38.2 million messages, each delivered to two
subscribers. Latency is end to end, from the moment the message was due to be published (so a
broker that pushes back pays for it) to the moment the subscriber has it.

**Every system that finished delivered all 38.2 million messages to both subscribers, exactly
once and in order.** Apache Iggy did not finish: two of its three nodes were OOM-killed at the
3 GB per-node cap within minutes, in both attempts.

- **Precog has the lowest p99 in calm and in the cascade: 4 ms and 37 ms**, using **1.15 of its 3
  cores**; every other system used 2.2–2.9 of its 3 cores, most of them close to saturation.
- **Kafka** is steady but slow at the median (13 ms), with its brokers at 2.8 of 3 cores: with 18
  symbol-keyed partitions, a 1 ms batch holds about one message per partition, so the CPU goes to
  per-batch work. Its p99.9 (149 ms) and worst case (500 ms) are the lowest measured, slightly
  below Precog's 176 ms and 594 ms.
- **Redpanda** and **Valkey** have the fastest medians (2.9 ms and 0.87 ms), but their p99 grows
  15× once the cascade starts (125 ms and 201 ms).
- **Pulsar**, **NATS JetStream** and **QuestDB** run at 270–400 ms p99 through the cascade;
  **RabbitMQ Streams** saturates its brokers (3.9 s p99). The Pulsar and RabbitMQ runs also
  saturated the client's core at their busiest (⚠): their Go clients cost the most CPU per
  message, so part of their latency is on the client side.

![End-to-end latency by system](docs/img/replay-1x-latency.svg)

<!-- TABLE -->
| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, cascade minutes | publish ack p99 | delivered | broker CPU (cores of 3) | client CPU, busiest 10 s (of 1) |
|---|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|
| harness floor (no broker) | 0.04 | 0.24 | 2.54 | 42.6 | 0.19 | 0.22 | 0.11 | all, in order | – | 0.38 |
| Precog | 1.55 | 26.5 | 176 | 594 | 3.97 | 37.2 | n/a | all, in order | 1.15 | 0.84 |
| Apache Kafka | 12.9 | 54.5 | 149 | 500 | 40.9 | 59.4 | 53.0 | all, in order | 2.77 | 0.92 |
| Redpanda | 2.91 | 110 | 308 | 599 | 8.06 | 125 | 110 | all, in order | 2.21 | 0.82 |
| Apache Pulsar | 22.0 | 234 | 440 | 761 | 119 | 268 | 186 | all, in order | 2.59 | 0.99 ⚠ saturated |
| NATS JetStream | 11.0 | 279 | 710 | 1.9 s | 23.1 | 326 | 506 | all, in order | 2.81 | 0.85 |
| QuestDB (1 node, 1 copy) | 40.0 | 294 | 766 | 1.2 s | 132 | 396 | 69.6 | all, in order | 2.72 | 0.69 |
| Valkey Streams | 0.87 | 371 | 1.4 s | 1.8 s | 13.9 | 201 | 439 | all, in order | 2.46 | 0.81 |
| RabbitMQ Streams | 169 | 4.6 s | 6.1 s | 6.7 s | 374 | 3.9 s | 569 | all, in order | 2.91 | 0.98 ⚠ saturated |
<!-- /TABLE -->

**Did not finish: Apache Iggy 0.10** (3-node VSR cluster). Two nodes were OOM-killed at the 3 GB
cap about two minutes into the warm-up, leaving no quorum; with the default config and again
with its memory budgets reduced for 3 GB nodes. Its memory grew with the data stored (3.1 GB
resident with 0.56 GB stored). Evidence: [`results/raw/replay-1x/iggy-oom.txt`](results/raw/replay-1x/iggy-oom.txt).

- **Calm** and **cascade** minutes: the median of the per-minute p99s before and after the
  cascade starts (the message rate triples within a minute, 10 minutes into the replay).
- **Publish ack**: from due time to the broker's acknowledgement. Precog's Go client reports
  acks lazily, so it is not measured for Precog.
- **Broker CPU**: average over the measured window, all of the system's containers, out of the 3
  cores they share. **Client CPU**: the benchmark client's busiest 10 seconds, out of its one core;
  ⚠ marks a run where the client was saturated, so part of that system's latency may be the
  client's.
- The harness floor is the same run with no broker: what the generator, pacer and recorders
  add on their own.

![p99 latency of each second through the replay](docs/img/replay-1x-timeline.svg)

Every number above, plus per-second and per-minute data, CPU and memory of every container, is
in [`results/replay-1x/`](results/replay-1x/). One run per system: treat differences of a few
milliseconds in the medians as noise, and the tails as the signal.

## At a tenth of the rate: Solace PubSub+

Solace PubSub+ is the capital-markets incumbent for market-data distribution, but its free
Standard edition caps ingress at **10,000 messages a second** (measured: the broker's receive
rate pinned at 10,000–10,060/s while the replay offered 17,000/s). That is below even the calm
minutes of the replay, so it cannot run the main scenario; Solace's paid editions lift the cap.
It runs instead in the same replay at **0.1× the rate** (4.6k msg/s on average, 9k/s in the
busiest second), as an HA group (a primary and a backup that both hold the message spool, and a
monitor): a message is acknowledged once both spools have it. Precog and Kafka ran the same
scenario as reference points.

<!-- TABLE-0.1x -->
| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, cascade minutes | publish ack p99 | delivered | broker CPU (cores of 3) | client CPU, busiest 10 s (of 1) |
|---|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|
| harness floor (no broker) | 0.11 | 0.63 | 4.09 | 141 | 0.79 | 0.46 | 0.43 | all, in order | – | 0.22 |
| Precog | 1.62 | 8.00 | 47.5 | 200 | 9.57 | 7.74 | n/a | all, in order | 0.77 | 0.51 |
| Apache Kafka | 5.05 | 40.8 | 69.6 | 187 | 19.8 | 45.2 | 39.9 | all, in order | 2.37 | 0.80 |
| Solace PubSub+ Standard (HA) | 3.13 | 45.1 | 488 | 911 | 32.1 | 39.0 | 175 | all, in order | 1.75 | 0.71 |
<!-- /TABLE-0.1x -->

Every message was delivered to both subscribers, once and in order, by all three. At this rate
Solace's median (3.1 ms) sits between Precog's (1.6 ms) and Kafka's (5.1 ms), and its p99 (45 ms)
is level with Kafka's, but its p99.9 (488 ms) and worst case (0.9 s) are the highest of the three.
Its two message-routing brokers used 1.75 cores for 4.6k msg/s. (Its Go client runs with Go's
default garbage collector, unlike the others: Solace's API frees C memory in finalizers.)

## What is replayed

The message stream is synthesised from a profile calibrated on public data (only the small
derived profile ships with the repository, not exchange data):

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
| Solace PubSub+ Standard | 10.26.0 (0.1× scenario only) | HA group: primary + backup spool every message, monitor arbitrates; acked once both spools have it | solace.dev/go/messaging (CGo) |
| QuestDB | 10.2.0 | **one node, one copy** (replication is Enterprise-only); WAL, no fsync. Not a broker: subscribers poll with SQL | go-questdb-client (ILP/HTTP), pgx |

Why these, and why not RocketMQ, Aeron, AutoMQ, WarpStream and others:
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
