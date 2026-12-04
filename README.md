# Market-data broker benchmark

**Which durable message broker keeps up when a market feed spikes?** This benchmark generates 18
minutes of crypto-futures market data (quotes, L2 order-book updates and trades for the 50 most
traded symbols), including a sudden spike in volume, against nine systems. Then it
pushes each one as hard as it will go. Every broker runs as a **3-node cluster that acknowledges
a message once 2 nodes hold it**, on the same hardware budget, and the clock runs from the
moment the exchange would have sent each message to the moment a subscriber has it.

**Batching correction:** the tables below are historical runs from before the normalized
batching policy. Kafka and Redpanda already shared 1 ms linger and a 1 MiB batch limit,
but the other adapters used different limits and some had no linger. Current code uses
one shared policy; [the audit](docs/BATCHING.md) explains the differences and how to rerun.
The old rankings have not been revalidated with the corrected adapters.

## At a glance

| System | Real-time load p99 | p99 during the spike | Broker CPU in the real-time load (cores of 3) | Max throughput (msg/s) | Lost at max throughput |
|---|---:|---:|---:|---:|---|
| **Fibre** | **15 ms** | **18 ms** | **0.99** | 497k | nothing |
| Apache Iggy | 34 ms | 35 ms | 2.73 | 529k | up to 48.6M unread |
| Redpanda | 37 ms | 40 ms | 2.47 | 492k | nothing |
| Apache Kafka | 39 ms | 40 ms | 2.73 | **594k** | nothing |
| QuestDB (1 node) | 585 ms | 524 ms | 2.70 | 132k | nothing |
| Apache Pulsar | 618 ms | 669 ms | 2.37 | 143k | up to 5.6M unread |
| NATS JetStream | 788 ms | 745 ms | 2.74 | 69k | up to 8.6M unread |
| Valkey Streams | 1.7 s | 1.5 s | 2.41 | 86k | up to 8.1M unread |
| RabbitMQ Streams | 136 s | 104 s | 2.91 | 315k | up to 60.6M unread |

*Real-time load: end-to-end latency at a live feed's own pace, one 18-minute run each. Max throughput:
median of three 5-minute runs at saturation, on 2 cores. "Lost" counts messages that the
subscribers never received because they fell behind and retention removed them.*

**What stands out:**

- **Fibre has the lowest latency at every percentile above the median**: p99 15 ms, p99.9
  66 ms, worst case 185 ms. It uses **one core where the others use 2.4–2.9 of 3**.
- **Kafka takes the most at saturation (594k msg/s)** but is slow at the market's pace (13 ms
  median). Its cost follows produce requests, not messages
  ([why](#why-kafka-is-slow-at-the-markets-pace-and-fast-at-saturation)).
- **Kafka, Fibre and Redpanda** are the only systems that sustain 490k+ msg/s with **every message
  delivered**. Iggy acknowledges more than Fibre, but its subscribers cannot keep up.
- **With two feed handlers publishing every message**, Fibre keeps one copy of **335k msg/s**,
  10× NATS JetStream, the only other system here that deduplicates across producers.
- In the real-time load **every system delivered all 38.2 million messages to both subscribers**, but
  RabbitMQ fell minutes behind the feed.

## The three scenarios

| | What it asks | How |
|---|---|---|
| [**Real-time load**](#1-real-time-load-a-feed-spike-at-market-pace) | How does each system behave when a feed suddenly spikes? A hypothetical scenario: the message rate triples within a minute and stays high. | 18 minutes at calibrated market rates: 35k msg/s on average, 210k/s in the busiest 100 ms. 3 cores for the system, 1 for the client. |
| [**Saturation**](#2-saturation-how-much-can-it-take) | How much can it take? | The same messages, as fast as the system acknowledges them: 8 publishers, up to 200k unacknowledged. 2 cores for the system, 2 for the client. 3 runs × 5 minutes. |
| [**Duplicate feeds**](#3-two-feed-handlers-one-copy) | Can it deduplicate an A/B feed? | Saturation with every message published twice, by two independent sets of publishers. |

## 1. Real-time load: a feed spike at market pace

15 measured minutes after 3 minutes of warm-up: 38.2 million messages, each delivered to two
subscribers. The spike starts 10 minutes in and triples the message rate within a minute.
Latency is measured open-loop, from the moment a message was due: a system that pushes back pays
for it.

![End-to-end latency by system](docs/img/replay-1x-latency.svg)

<!-- TABLE -->
| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, spike minutes | publish ack p99 | delivered |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| harness floor (no broker) | 0.04 | 0.24 | 2.00 | 67.3 | 0.17 | 0.19 | 0.08 | all, in order |
| Fibre | 1.40 | 15.4 | 66.2 | 185 | 4.64 | 18.1 | 20.4 | all, in order |
| Apache Iggy | 6.37 | 34.3 | 77.4 | 256 | 19.7 | 35.4 | 29.6 | all, in order |
| Redpanda | 5.45 | 37.4 | 125 | 391 | 14.8 | 40.3 | 38.9 | all, in order |
| Apache Kafka | 13.1 | 38.9 | 112 | 347 | 34.4 | 40.0 | 37.5 | all, in order |
| QuestDB (1 node, 1 copy) | 38.0 | 585 | 1.3 s | 2.2 s | 128 | 524 | 149 | all, in order |
| Apache Pulsar | 34.1 | 618 | 965 | 1.6 s | 115 | 669 | 525 | all, in order |
| NATS JetStream | 13.3 | 788 | 4.2 s | 7.8 s | 22.2 | 745 | 1.3 s | all, in order |
| Valkey Streams | 0.79 | 1.7 s | 2.4 s | 2.8 s | 95.4 | 1.5 s | 1.8 s | all, in order |
| RabbitMQ Streams | 1.7 s | 135.8 s | 152.0 s | 155.5 s | 168 | 103.9 s | 1.5 s | all, in order |
<!-- /TABLE -->

How to read it:

- **Calm** and **spike**: the median of the per-minute p99s before and after the spike starts.
- **Publish ack**: from the moment a message was due to the broker's durable acknowledgement.
- **Harness floor**: the same run with no broker, which is what the benchmark client adds on its own.

What it shows:

- **Fibre, Iggy, Redpanda and Kafka** stay under 41 ms p99 through the spike. Fibre's tail is
  half of the next one's, on about 40% of their CPU.
- **Valkey** has the fastest median (0.79 ms), but its p99 grows 16× once the spike starts.
- **QuestDB, Pulsar, NATS and Valkey** reach 0.5–1.5 s p99 in the spike.
- **RabbitMQ** saturates its brokers and the client's core, and falls more than two minutes
  behind. Pulsar also saturated the client's core (⚠ below). Their Go clients cost the most
  CPU per message, so part of their latency is on the client side.

### What it cost

Every system was offered the same messages on the same schedule, so throughput is the same
wherever a system kept up. What differs is the CPU and memory that took.

<!-- TABLE-RES -->
| System | delivered msg/s, average | delivered msg/s, busiest second | MB/s | broker CPU (cores of 3) | broker CPU per message (µs) | broker memory, peak | client CPU, busiest 10 s (of 1) |
|---|---:|---:|---:|---:|---:|---:|---:|
| harness floor (no broker) | 38k | 84k | 7.2 | – | – | – | 0.40 |
| Fibre | 38k | 84k | 7.2 | 0.99 | 26 | 3.6 GiB | 0.89 |
| Apache Pulsar | 38k | 103k | 7.2 | 2.37 | 62 | 15.7 GiB | 0.99 ⚠ saturated |
| Valkey Streams | 38k | 109k | 7.2 | 2.41 | 63 | 18.5 GiB | 0.82 |
| Redpanda | 38k | 85k | 7.2 | 2.47 | 65 | 8.0 GiB | 0.91 |
| QuestDB (1 node, 1 copy) | 38k | 130k | 7.2 | 2.70 | 71 | 7.9 GiB | 0.71 |
| Apache Kafka | 38k | 84k | 7.2 | 2.73 | 72 | 10.0 GiB | 0.96 |
| Apache Iggy | 38k | 84k | 7.2 | 2.73 | 72 | 7.8 GiB | 0.93 |
| NATS JetStream | 38k | 112k | 7.2 | 2.74 | 72 | 5.1 GiB | 0.92 |
| RabbitMQ Streams | 34k | 149k | 7.2 | 2.91 | 76 | 10.4 GiB | 0.99 ⚠ saturated |
<!-- /TABLE-RES -->

- **Broker CPU** is averaged over the measured window across all of a system's containers, out
  of the 3 cores they share. **Per message** divides that CPU by the messages published; each
  one is written, replicated and read twice.
- **Broker memory** is the peak shown by `docker stats`, which includes page cache in active
  use. The log-structured brokers fill it up to their 3 GB-per-node caps.
- A **busiest second** above 84k/s means the system delivered a backlog in a burst.
- **⚠** marks a run where the client was saturated.

![p99 latency of each second through the real-time load](docs/img/replay-1x-timeline.svg)

There is one run per system, so treat a few milliseconds' difference in the medians as noise
and the tails as the signal. Everything, including per-second and per-minute data and every
container's CPU and memory, is in [`results/replay-1x/`](results/replay-1x/).

## 2. Saturation: how much can it take?

The same messages, topics and two subscribers, sent as fast as each system acknowledges them by
8 publishers with up to 200,000 messages unacknowledged. The system's back-pressure sets the
pace.

The system gets 2 cores and the client 2, so the client is not the limit: on its own it pushes
1.27 million msg/s. Each system runs 3 times, each with 1 minute of warm-up and 5 measured
minutes. The table shows:

- the median run;
- the range across the three runs;
- the **sustained floor**, the 5th percentile of the median run's 10-second windows;
- how much the per-second rate varied.

Retention is capped so that minutes at full speed fit the disk, so a subscriber that falls too
far behind loses messages. Kafka, Redpanda, NATS and RabbitMQ keep 128 MB per partition or
stream, Iggy 1.5 GB per topic, and Valkey 200k entries per stream.

![Throughput at saturation](docs/img/saturate-throughput.svg)

<!-- TABLE-SAT -->
| System | acknowledged msg/s, median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivered, worst run | client CPU, busiest 10 s (of 2) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| harness floor (no broker) | **1,270k** | 1 run | 257 | 1,186k | 9% | 1,270k | 11.7 | 53.9 | – | – | – | all, in order | 1.90 |
| Apache Kafka | **594k** | 540k–602k (3 runs) | 121 | 523k | 31% | 594k | 231 | 1.2 s | 1.62 | 2.7 | 11.6 GiB | all, in order | 1.69 |
| Apache Iggy | **529k** | 523k–530k (3 runs) | 107 | 480k | 30% | 384k | 1.4 s | 30.3 s | 1.73 | 3.3 | 6.3 GiB | **48,605,844 missing** | 1.34 |
| Fibre | **497k** | 471k–501k (3 runs) | 101 | 432k | 14% | 497k | 183 | 1.1 s | 0.91 | 1.8 | 2.9 GiB | all, in order | 1.62 |
| Redpanda | **492k** | 473k–518k (3 runs) | 100 | 388k | 36% | 492k | 247 | 1.5 s | 1.23 | 2.5 | 15.7 GiB | all, in order | 1.47 |
| RabbitMQ Streams | **315k** | 306k–327k (3 runs) | 64 | 277k | 24% | 157k | 24.3 s | 76.0 s | 1.78 | 5.6 | 5.8 GiB | **60,631,257 missing** | 1.82 |
| Apache Pulsar | **143k** | 128k–153k (3 runs) | 30 | – | 43% | 144k | 2.4 s | 51.2 s | 0.72 | 5.0 | 5.1 GiB | **5,642,466 missing**, 369,785 duplicates, 172 out of order, 200,000 publishes failed | 1.97 ⚠ saturated |
| QuestDB (1 node, 1 copy) | **132k** | 101k–134k (3 runs) | 27 | 115k | 21% | 132k | 113 | 3.5 s | 1.88 | 14.3 | 3.3 GiB | all, in order | 0.80 |
| Valkey Streams | **86k** | 83k–87k (3 runs) | 18 | 58k | 42% | 62k | 17.4 s | 31.0 s | 1.97 | 22.9 | 8.9 GiB | **8,130,555 missing** | 0.50 |
| NATS JetStream | **69k** | 66k–75k (3 runs) | 14 | 59k | 27% | 63k | 359 | 158.3 s | 1.96 | 28.6 | 7.1 GiB | **8,592,686 missing**, 1 publishes failed | 0.96 |
<!-- /TABLE-SAT -->

- **Kafka (594k msg/s), Fibre (497k) and Redpanda (492k)** take the most with nothing lost.
- **Fibre is the steadiest.** Its rate varies 14% per second, against 31% for Kafka and 36% for
  Redpanda. It does this on **under 1 of its 2 cores** and with the least memory: 2.9 GiB of RSS
  for three nodes, against 11.6 and 15.7 GiB. Its limit is the latency of its acknowledgement
  path, not CPU.
- **Apache Iggy** acknowledges 529k msg/s, but its subscribers deliver only 384k. Retention then
  removes up to 48.6 million messages they had not read. **RabbitMQ, Valkey and NATS** lose
  unread messages the same way. In production those subscribers would have lost data.
- **Pulsar's** Go client used both client cores (⚠), so the broker's own ceiling may be higher.
  Its worst run also had publishes time out, resent copies (duplicates) and losses.
- **QuestDB** ingests 132k msg/s on a single node. **Valkey** reaches 86k: its primary is
  single-threaded and waits for a replica on every batch.
- Latency at saturation is mostly queueing behind the 200,000 outstanding messages. Use the
  real-time load to compare latency.

Fibre runs its multi-threaded runtime here, its documented setting for peak throughput. The
real-time load uses its default, single-threaded runtime.

## 3. Two feed handlers, one copy

Trading systems often run two feed handlers on the same exchange feed (A/B redundancy) and
deduplicate downstream. Here every message is published twice, by two independent sets of 8
publishers, with the same dedup id (symbol, channel and sequence number). The system has to keep
one copy.

Only **Fibre** (`dedup_window_ms`) and **NATS JetStream** (`Nats-Msg-Id`) deduplicate across
producers; both use a 2-minute window. Kafka's and Redpanda's idempotent producers only drop a
producer's own retries. Throughput is counted in unique messages per second (copies
acknowledged ÷ 2), over 3 runs of 5 minutes.

<!-- TABLE-DEDUP -->
| System | unique msg/s (copies acked / 2), median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivered, worst run | client CPU, busiest 10 s (of 2) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Fibre | **335k** | 329k–352k (3 runs) | 69 | 273k | 18% | 335k | 147 | 495 | 0.95 | 2.8 | 4.3 GiB | 636 duplicates, 8,617,668 out of order | 1.85 |
| NATS JetStream | **32k** | 31k–34k (3 runs) | 7 | 28k | 51% | 32k | 1.4 s | 52.5 s | 1.98 | 61.9 | 9.5 GiB | **1,670,585 missing**, 3 out of order, 19 publishes failed | 1.10 |
<!-- /TABLE-DEDUP -->

- **Fibre keeps one copy of 335k msg/s** while answering 670k copies a second. A duplicate is
  checked and answered, but not stored, replicated or delivered.
- **Fibre lost nothing.** In one run of three, 636 duplicates (about one in 200,000) got through
  to the subscribers; the other two had none.
- **Messages arrive out of order.** Either feed's copy may be the one kept, so about 7% of
  messages reach subscribers after a later sequence number of the same symbol.
- **NATS JetStream keeps 32k msg/s** with its servers CPU-bound, and 1.7 million unread messages
  aged out of its 128 MB streams.
- **The NATS driver treats error 10158 as a deduplicated copy.** JetStream returns 10158
  ("duplicate message id is in process") when a copy arrives while the other copy is still being
  replicated.

## Why Kafka is slow at the market's pace and fast at saturation

Kafka's brokers use **fewer cores at 594k msg/s (1.62 of 2) than in the real-time load at 38k msg/s (2.73
of 3)**. Its cost follows produce requests, not messages, and how much a request carries depends
on the load. The driver can count what the producers write (`-opt batch_stats=true`).
[`scripts/kafka-analysis.sh`](scripts/kafka-analysis.sh) runs it on 4 minutes of the real-time load
around the spike start, and on 2 minutes of saturation
([`results/kafka-analysis/`](results/kafka-analysis/)):

| Kafka | msg/s (10 s averages) | produce requests/s | records per batch | broker cores | CPU per message | e2e p50 |
|---|---:|---:|---:|---:|---:|---:|
| real-time load, linger 1 ms (as benchmarked) | 13k → 69k | ~5,500, flat | 3 → 10 | 2.82 of 3 | 60 µs | 11.4 ms |
| real-time load, linger 5 ms (the Java client's default) | 13k → 69k | ~2,100, flat | 5 → 15 | 2.24 of 3 | 48 µs | 5.9 ms |
| saturation | 684k | ~1,100 | ~200 | 1.67 of 2 | 2.4 µs | 173 ms |

**At the real-time load's pace**, the brokers are CPU-bound on produce requests (plus the replicas' and
subscribers' fetches), whatever the message rate. When the spike triples the rate, batches
grow instead and messages wait. Symbol keys spread each topic over 6 partitions, so a 1 ms window
holds only a few records per partition.

**At saturation**, with 200,000 messages outstanding, every batch carries about 200 records and
the cost per request all but vanishes. Full batches written sequentially are what Kafka is built
for.

These historical runs gave clients with a configured batching window 1 ms; Iggy, Valkey and
RabbitMQ used queue draining or dynamic batching instead. That costs Kafka in the real-time load;
the Java client's default, 5 ms, halves its median. On the same window, minutes 2–4:

| | linger 1 ms: p50 / per-minute p99 / broker cores | linger 5 ms: p50 / per-minute p99 / broker cores |
|---|---|---|
| Fibre | 1.1 ms / 10, 12, 10 ms / 1.02 | 3.3 ms / 7, 10, 19 ms / 0.60 |
| Apache Kafka | 11.4 ms / 32, 31, 35 ms / 2.82 | 5.9 ms / 17, 24, 19 ms / 2.24 |

At 5 ms Kafka's tail comes within reach of Fibre's. Fibre keeps the lower median at 1 ms, and at
either setting uses well under half of Kafka's CPU.

## The setup

### What is generated

The stream is synthesised from a small profile calibrated on public exchange data: per-symbol
rates, sizes and how bursts cluster. No exchange data ships with the repository.

| Channel | Rate in the real-time load | Size | Shape |
|---|---|---|---|
| **Trades** | 3.8k–20k/s, in bursts of fills from one taker order | ~125 B | trade counts and price paths per minute; fills and sizes per order |
| **Quotes** (best bid/offer) | 2.3 per trade: 9k–46k/s | ~135 B | quote-to-trade ratio |
| **L2** (order-book diffs) | ~19/s per symbol, ~960/s | 0.3–9 KB (about 50 levels) | incremental book updates |
| **All** | 35k/s average, 67k/s busiest minute, 210k/s busiest 100 ms | 7 MB/s average | |

Bursts are correlated across symbols, as in the data: a lognormal burst factor per 100 ms with
a market-wide component.

![Message rate over the real-time load](docs/img/replay-1x-rate.svg)

### The systems

Every broker replicates each message to 3 nodes and acknowledges once 2 hold it. None fsyncs
before acknowledging: durability rests on replication, as with Kafka's defaults.

| System | Version | Replication as configured | Go client |
|---|---|---|---|
| Fibre | main at aaf195e (`ghcr.io/aperiodic-io/precog`, pinned by digest) | leaderless, acked on 2 of 3, fsync within 100 ms | fibre-client (`github.com/aperiodic-io/precog-client/go`) |
| Apache Kafka | 4.2.0 (KRaft) | RF 3, `acks=all`, `min.insync.replicas=2` | franz-go |
| Redpanda | 25.3.1 | Raft RF 3, `write_caching_default=true` | franz-go |
| NATS JetStream | 2.12 | R3 streams | nats.go |
| Apache Pulsar | 4.2.4 | ensemble 3 / write quorum 3 / ack quorum 2, journal fsync off | pulsar-client-go |
| RabbitMQ Streams | 4.2 | 3 replicas, majority confirms | rabbitmq-stream-go-client |
| Apache Iggy | 0.10.1-edge.2 (pre-release) | VSR, RF 3, durability `replicated` | iggy Go SDK (same tag) |
| Valkey Streams | 9.0 | primary + 2 replicas, `WAIT 1` per batch, AOF every second | valkey-go |
| QuestDB | 10.2.0 | **one node, one copy** (replication is Enterprise-only); WAL, no fsync. Not a broker: subscribers poll with SQL | go-questdb-client (ILP/HTTP), pgx |

[`docs/ALTERNATIVES.md`](docs/ALTERNATIVES.md) explains why these were chosen, and why not
RocketMQ, Aeron, AutoMQ, WarpStream and others.

### The machine

The benchmark ran on one 4-vCPU, 15 GB VM:

- **Cores**: all of a system's containers share the same cores (3 in the real-time load, 2 at
  saturation), however many containers it runs. The client has the rest.
- **Memory**: each node is capped at 3 GB.
- **Network**: the three nodes of a cluster share one host and one disk. Round trips are tens of
  microseconds, not a data centre's 0.1–1 ms, so absolute latencies are lower than in production.
  The comparison between systems is what this measures.

[`docs/METHODOLOGY.md`](docs/METHODOLOGY.md) covers the model, the topology, every system's
configuration, how the client keeps out of the way, and the limitations.

## Run it

You need Linux, Docker with Compose, 4 vCPUs, 15 GB of memory, and Go 1.26+.

One system, one real-time load run (about 20 minutes):

```bash
scripts/run.sh fibre
```

Every system, one scenario: `replay-1x` (about 3.5 hours), `saturate` (about 4 hours) or
`saturate-dedup`. The script then rewrites the tables and charts:

```bash
scripts/run-all.sh replay-1x
```

```bash
scripts/run-all.sh saturate kafka fibre
```

Useful flags for `scripts/run.sh <system> [flags]`:

- `-minutes 3 -warmup 1`: a quick run.
- `-offset 11`: start at the spike.
- `-scale 2`: double every rate.
- `-opt key=value`: a driver option, such as `-opt linger=5ms`.

Each run writes `results/<label>.json`.

To see the generated feed without a broker:

```bash
go run ./cmd/mdgen -samples 2
```

To rebuild the profile from public data, or calibrate another day or venue (data sources: `docs/METHODOLOGY.md`):

```bash
python3 calibrate/calibrate.py --day 2025-10-10 --window 21:05 --minutes 15
```

## Layout

| Path | What |
|---|---|
| `calibrate/calibrate.py` | builds a profile from public exchange data |
| `profiles/` | the calibrated profile the real-time load uses |
| `internal/gen` | the market-data generator |
| `internal/bench` | pacing, measurement, results |
| `internal/drivers` | one file per system |
| `cmd/mdbench`, `cmd/mdgen` | the benchmark, and the generator on its own |
| `systems/<system>` | each cluster's Docker Compose file and config |
| `scripts/` | run, sample resources, report, Kafka analysis |
| `results/` | every run's full result: per-second timeline, per-minute percentiles, resources |

## Licence

Apache-2.0. The brokers keep their own licences.
