# Market-data broker benchmark

How do durable message brokers cope with a real market? This benchmark replays **18 minutes of
Binance USD-M futures around the 10 October 2025 liquidation cascade** — quotes, L2 order-book
updates and trades for the 50 most traded symbols, all at once, one topic per channel — against
eight brokers, each running as a 3-node cluster that acknowledges a message once 2 nodes hold it,
and QuestDB, the tick database, as a single node (its open-source edition has no replication).
It measures what a trading system feels: the time from the moment the exchange would have sent a
message to the moment a subscriber has it.

## Results

One 4-vCPU VM; each system's containers share 3 cores and the benchmark client has the fourth.
15 measured minutes after 3 minutes of warm-up: 38.2 million messages, each delivered to two
subscribers. Latency is end to end, from the moment the message was due to be published (so a
broker that pushes back pays for it) to the moment the subscriber has it.

**Every system delivered all 38.2 million messages to both subscribers, exactly once and in
order.**

- **Precog has the lowest p99 in calm and in the cascade: 4 ms and 37 ms**, using **1.15 of its 3
  cores**; every other system used 2.2–2.9 of its 3 cores, most of them close to saturation.
- **Kafka** is steady but slow at the median (13 ms), with its brokers at 2.8 of 3 cores: with 18
  symbol-keyed partitions and a 1 ms linger its batches carry 3–9 records, so the CPU goes to
  per-request work. Its p99.9 (149 ms) and worst case (500 ms) are the lowest measured, slightly
  below Precog's 176 ms and 594 ms. With its own default linger, 5 ms, its median halves and its
  cascade p99 comes level with Precog's ([why](#why-kafka-is-slow-in-the-replay-and-fastest-at-saturation)).
- **Apache Iggy** (0.10.1-edge.2, its newest build) is next in the cascade: 88 ms p99, 8.6 ms
  median, on 2.7 of its 3 cores. (Its 0.10.0 release was OOM-killed at 3 GB per node here.)
- **Redpanda** and **Valkey** have the fastest medians (2.9 ms and 0.87 ms), but their p99 grows
  15× once the cascade starts (125 ms and 201 ms).
- **Pulsar**, **NATS JetStream** and **QuestDB** run at 270–400 ms p99 through the cascade;
  **RabbitMQ Streams** saturates its brokers (3.9 s p99). The Pulsar and RabbitMQ runs also
  saturated the client's core at their busiest (⚠): their Go clients cost the most CPU per
  message, so part of their latency is on the client side.
- **Throughput at saturation** ([below](#throughput-at-saturation); 2 cores for the system,
  median of 3 five-minute runs): Kafka 596k msg/s, Redpanda 474k, Precog 396k (the steadiest,
  on under 1 core and the least memory), all with nothing lost; Iggy, RabbitMQ, Valkey and NATS
  lost unread messages when their subscribers fell behind.
- **Two feed handlers, one copy** ([below](#two-feed-handlers-one-copy-broker-side-deduplication)):
  with every message published twice, Precog keeps one copy of 229k msg/s, NATS JetStream 26k.

![End-to-end latency by system](docs/img/replay-1x-latency.svg)

<!-- TABLE -->
| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, cascade minutes | publish ack p99 | delivered |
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

**Precog's row is its release image** (`ghcr.io/aperiodic-io/precog@sha256:33cab9d4…`) with the
release-era Go client, as measured. The tree now runs Precog's published image of main at
12f8a48, whose client the benchmark uses (the release speaks an older peer protocol); on the
same day, main's replay had a p99 of 211 ms, p99.9 1.8 s and worst case 2.6 s against the
release's 47 ms, 279 ms and 592 ms, with acknowledgement stalls in the cascade
(aperiodic-io/precog#527, [`results/precog-build-comparison/`](results/precog-build-comparison/)).
To reproduce the row, run the benchmark at commit eb249d2.

**Apache Iggy** runs 0.10.1-edge.2, the newest pre-release, with its memory budgets sized for
3 GB nodes (`systems/iggy/make-config.py`). Its 0.10.0 release did not finish: two of three nodes
were OOM-killed about two minutes in, in both attempts (its journals default to 8 GiB per node).
Evidence: [`results/raw/replay-1x/iggy-oom.txt`](results/raw/replay-1x/iggy-oom.txt).

- **Calm** and **cascade** minutes: the median of the per-minute p99s before and after the
  cascade starts (the message rate triples within a minute, 10 minutes into the replay).
- **Publish ack**: from due time to the broker's acknowledgement. Precog's Go client reports
  acks lazily, so it is not measured for Precog.
- The harness floor is the same run with no broker: what the generator, pacer and recorders
  add on their own.

### CPU, memory and throughput in the same run

Every system was offered the same 38.2 million messages on the same schedule, so delivered
throughput is the same wherever a system kept up; what differs is what it cost.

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

- **Delivered msg/s**: at subscriber 0, over the 15 measured minutes; the busiest second is
  higher than the replay's 84k/s where a system delivered a backlog in a burst.
- **Broker CPU**: average over the measured window, all of the system's containers, out of the 3
  cores they share; **per message**: that CPU time divided by the messages published (each is
  written, replicated and read twice).
- **Broker memory**: peak of the containers' memory less inactive page cache, as `docker stats`
  shows it, so it includes page cache in active use: the log-structured brokers fill it up to
  their 3 GB-per-node caps.
- **Client CPU**: the benchmark client's busiest 10 seconds, out of its one core; ⚠ marks a run
  where the client was saturated, so part of that system's latency may be the client's.

![p99 latency of each second through the replay](docs/img/replay-1x-timeline.svg)

Every number above, plus per-second and per-minute data, CPU and memory of every container, is
in [`results/replay-1x/`](results/replay-1x/). One run per system: treat differences of a few
milliseconds in the medians as noise, and the tails as the signal.

## Throughput at saturation

The replay asks how a system behaves at the market's own rate. This run asks how much it can
take: the same messages, topics and two subscribers, sent **as fast as each system accepts
them** by 8 publishers with up to 200,000 messages unacknowledged at once (the system's
back-pressure sets the pace). Each system runs **3 times, 1 minute of warm-up and 5 measured
minutes each**; the table shows the median run, the range across runs, and how steady the
median run was: its **sustained floor** (the 5th percentile of its 10-second windows) and the
variation of its per-second rate. Here the system gets **2 cores** and the client **2**, so the
client is not the limit (on its own it pushes 1.25 million msg/s). Retention is capped (128 MB
per partition or stream for Kafka, Redpanda, NATS and RabbitMQ, 1.5 GB per topic for Iggy, 200k
entries per stream for Valkey) so that minutes at full speed fit the disk: a subscriber that
falls further behind loses messages, and the table shows it.

![Throughput at saturation](docs/img/saturate-throughput.svg)

<!-- TABLE-SAT -->
| System | acknowledged msg/s, median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivered, worst run | client CPU, busiest 10 s (of 2) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| harness floor (no broker) | **1,247k** | 1 run | 253 | 1,181k | 6% | 1,247k | 16.2 | 57.2 | – | – | – | all, in order | 1.90 |
| Apache Kafka | **596k** | 584k–597k (3 runs) | 122 | 474k | 31% | 596k | 178 | 976 | 1.60 | 2.7 | 11.6 GiB | all, in order | 1.64 |
| Apache Iggy | **511k** | 508k–530k (3 runs) | 104 | 437k | 23% | 499k | 371 | 24.4 s | 1.81 | 3.5 | 11.7 GiB | **8,601,467 missing** | 1.52 |
| Redpanda | **474k** | 472k–511k (3 runs) | 97 | 400k | 39% | 474k | 252 | 1.6 s | 1.17 | 2.5 | 8.0 GiB | all, in order | 1.48 |
| Precog | **396k** | 389k–427k (3 runs) | 80 | 331k | 19% | 396k | 182 | 1.8 s | 0.96 | 2.4 | 2.9 GiB | all, in order | 1.51 |
| RabbitMQ Streams | **276k** | 246k–283k (3 runs) | 56 | 229k | 20% | 266k | 11.2 s | 35.7 s | 1.88 | 6.8 | 3.1 GiB | **15,003,149 missing** | 1.84 |
| Precog (single-threaded runtime) | **229k** | 184k–297k (3 runs) | 47 | 116k | 34% | 229k | 297 | 4.2 s | 0.66 | 2.9 | 2.8 GiB | all, in order | 1.38 |
| Apache Pulsar | **142k** | 133k–152k (3 runs) | 29 | 126k | 28% | 136k | 1.7 s | 67.8 s | 1.11 | 7.8 | 5.2 GiB | 255,540 duplicates | 1.95 ⚠ saturated |
| QuestDB (1 node, 1 copy) | **81k** | 77k–85k (3 runs) | 17 | 64k | 24% | 81k | 118 | 5.7 s | 1.88 | 23.4 | 3.4 GiB | all, in order | 0.72 |
| Valkey Streams | **64k** | 64k–67k (3 runs) | 13 | 38k | 41% | 46k | 22.2 s | 43.3 s | 1.96 | 30.6 | 8.0 GiB | **5,942,185 missing** | 0.46 |
| NATS JetStream | **53k** | 48k–62k (3 runs) | 11 | 46k | 37% | 34k | 6.6 s | 177.9 s | 1.96 | 36.7 | 12.3 GiB | **3,384,458 missing**, 31 publishes failed | 0.80 |
<!-- /TABLE-SAT -->

- **Kafka (596k msg/s), Redpanda (474k) and Precog (396k)** take the most with nothing lost.
  Kafka, so CPU-bound in the replay, uses less CPU here at 15× the rate: its batches fill
  ([why](#why-kafka-is-slow-in-the-replay-and-fastest-at-saturation)). Its throughput did not rise with a larger window; Precog's rose with it, its brokers on
  under 1 of their 2 cores and its acknowledgements taking 0.3 s at the median, longer than
  delivery to the subscribers (0.18 s): its limit is the latency of its acknowledgement path,
  not CPU. Precog is the steadiest of the three
  (19% variation per second, against 31% and 39%) and uses the least memory (2.9 GiB RSS for
  three nodes, against 11.6 and 8.0).
- **Apache Iggy** acknowledges 511k msg/s, but its subscribers fall behind and up to 8.6 million
  unread messages per run are removed by retention; **RabbitMQ** (276k), **Valkey** (64k) and **NATS**
  (53k) lose unread messages the same way. In production those subscribers would have lost data.
- **Pulsar** reaches 142k msg/s with its Go client using both client cores (⚠), so its own
  ceiling may be higher; its client resent 256k messages after timeouts (duplicates).
- **QuestDB** ingests 81k msg/s on one node; **Valkey** 64k, its primary single-threaded and
  waiting for a replica per batch.
- Memory here is resident memory (RSS), without page cache. Latency at saturation is mostly
  queueing behind the 200,000 outstanding messages; the replay is the place to compare latency.

**Precog's two layers.** For this run Precog is a build of its latest main (12f8a48) with the
multi-threaded runtime, and its Go client from the same commit with a non-blocking
acknowledgement API (`Producer.Reap`, `Oldest`, `Reaped`, merged upstream in
[aperiodic-io/precog#501](https://github.com/aperiodic-io/precog/pull/501)); the
replays use the pinned release image. On the same build, the single-threaded runtime takes 229k
msg/s (184k–297k), so the multi-threaded one is worth about 70%. The release image with the
earlier client and the earlier, shorter protocol (4 publishers, 100,000 outstanding, 3 minutes)
took 393k msg/s when re-run on the same day, level with the tuned setup. A day earlier that same
configuration had measured 594k: single short runs on a shared VM move by that much, which is
why every number here is the median of three 5-minute runs.

### Two feed handlers, one copy: broker-side deduplication

Trading systems often run two feed handlers on the same exchange feed (A/B redundancy) and
deduplicate downstream. In this variant of the saturation run every message is published twice,
by two independent sets of 8 publishers, with the same dedup id (symbol, channel, sequence
number), and the system has to keep one copy. Only **Precog** (`dedup_window_ms`, here 2 minutes)
and **NATS JetStream** (`Nats-Msg-Id`, a 2-minute duplicate window) deduplicate across producers;
Kafka's and Redpanda's idempotent producers only drop a producer's own retries. Throughput is
unique messages per second (copies acknowledged ÷ 2); 3 runs of 5 minutes each.

<!-- TABLE-DEDUP -->
| System | unique msg/s (copies acked / 2), median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivered, worst run | client CPU, busiest 10 s (of 2) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Precog | **229k** | 211k–242k (3 runs) | 47 | 197k | 18% | 229k | 201 | 585 | 1.00 | 4.4 | 4.2 GiB | 13,800 duplicates, 4,145,374 out of order | 1.72 |
| NATS JetStream | **26k** | 24k–27k (3 runs) | 6 | 20k | 48% | 23k | 1.4 s | 165.8 s | 1.97 | 75.0 | 9.4 GiB | **526,155 missing**, 65 out of order, 9 publishes failed | 1.03 |
<!-- /TABLE-DEDUP -->

- **Precog keeps one copy of 229k msg/s** (211k–242k across runs) while acknowledging 458k
  copies/s, more copies than the 396k msg/s it stores without deduplication: a duplicate is
  checked and answered, not stored, replicated or delivered. Nothing was lost; in one run of
  three, **13,800 duplicates (0.018%) got through** to both subscribers, the other two runs had
  none. About 5% of messages reach subscribers before a lower sequence number of the same
  symbol, since either feed's copy may be the one kept (NATS kept sequence order).
- **NATS JetStream keeps one copy of 26k msg/s** (24k–27k), its servers CPU-bound; its
  subscribers fell behind and 526k unread messages aged out of the 128 MB streams. A second
  copy that arrives while the first is still being replicated is refused with error 10158
  ("duplicate message id is in process"); the driver counts that as deduplicated.

### Why Kafka is slow in the replay and fastest at saturation

Kafka's brokers used **fewer cores at 596k msg/s (1.60 of 2) than in the replay at 38k msg/s
(2.77 of 3)**. Its cost follows produce requests, not messages, and what a request carries depends
on the load. Counting what the producers wrote (`-opt batch_stats=true`) on 4 minutes of the
replay around the cascade start, and at saturation
([`results/kafka-analysis/`](results/kafka-analysis/)):

| Kafka | msg/s | produce requests/s | records per batch | broker cores | broker CPU per message | e2e p50 |
|---|---:|---:|---:|---:|---:|---:|
| replay, linger 1 ms (as benchmarked) | 18k → 67k | ~4,000, flat | 3 → 9 | 2.73 of 3 | 58 µs | 14 ms |
| replay, linger 5 ms (Kafka's default) | 18k → 67k | ~2,100, flat | 5 → 14 | 2.32 of 3 | 49 µs | 6.3 ms |
| saturation | 577k | ~900 | ~200 | 1.77 of 2 | 3.1 µs | 206 ms |

In the replay the brokers are CPU-bound at about 4,000 produce requests a second (plus the
replicas' and subscribers' fetches), whatever the message rate: when the cascade triples the
rate, batches grow from 3 to 9 records instead, and messages wait. At saturation, with 200,000
messages outstanding, every batch carries about 200 records and the per-request cost all but
vanishes: full batches written sequentially are what Kafka is built for.

The 1 ms linger, the benchmark's setting for every client that has one, costs Kafka in the
replay. On the same 4-minute window, with each system's linger at 1 ms and at 5 ms (minutes
after the first; Precog's release image):

| | linger 1 ms: p50 / per-minute p99 / broker cores | linger 5 ms: p50 / per-minute p99 / broker cores |
|---|---|---|
| Precog | 1.4 ms / 31, 22, 79 ms / 1.27 | 3.6 ms / 14, 23, 12 ms / 0.73 |
| Apache Kafka | 14.2 ms / 70, 60, 58 ms / 2.73 | 6.3 ms / 44, 21, 22 ms / 2.32 |

At 5 ms Kafka's tail through the cascade is level with Precog's, and its median within 3 ms;
Precog keeps the lower median at 1 ms and uses a third of Kafka's CPU at either setting.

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
| Precog | replay results: the pinned release image; saturation results and the tree: Precog's published image of main at 12f8a48 (multi-threaded runtime at saturation) | leaderless, acked on 2 of 3, fsync within 100 ms | precog-client/go (replays: the release-era client; saturation: from main, with a non-blocking ack API) |
| Apache Kafka | 4.2.0 (KRaft) | RF 3, `acks=all`, `min.insync.replicas=2` | franz-go |
| Redpanda | 25.3.1 | Raft RF 3, `write_caching_default=true` | franz-go |
| NATS JetStream | 2.12 | R3 streams | nats.go |
| Apache Pulsar | 4.2.4 | ensemble 3 / write quorum 3 / ack quorum 2, journal fsync off | pulsar-client-go |
| RabbitMQ Streams | 4.2 | 3 replicas, majority confirms | rabbitmq-stream-go-client |
| Apache Iggy | 0.10.1-edge.2 (pre-release) | VSR, RF 3, durability `replicated` | iggy Go SDK (same tag) |
| Valkey Streams | 9.0 | primary + 2 replicas, `WAIT 1` per batch, AOF every second | valkey-go |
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

The other scenarios: `saturate` (3 runs of each system, about 3.5 hours) and
`saturate-dedup` (Precog and NATS JetStream with two duplicate feeds), for example:

```bash
scripts/run-all.sh saturate kafka precog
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
