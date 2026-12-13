# Market-data broker benchmark

How message brokers carry one day of Binance USDⓈ-M market data (50 symbols: trades, book
tickers and depth updates) from feed handlers to subscribers. Eight benchmarks on the same
data:

| Benchmark | Question |
|---|---|
| [Real-time load](#real-time-load) | What latency does the day's busiest 18 minutes get at the recorded rate? |
| [Multiples of the load](#multiples-of-the-real-time-load) | Where does each system leave the 10 ms target, from x1 to x10? |
| [1 ms linger](#with-1-ms-linger) | What does a 1 ms producer batching window change? |
| [5 ms linger](#with-5-ms-linger) | And a 5 ms one? |
| [Slow and late subscribers](#a-slow-and-a-late-subscriber) | Does a reader that falls behind, or one replaying history, slow the live ones? |
| [Saturation](#saturation) | How many messages a second does each system take? |
| [Two feed handlers](#two-feed-handlers-one-copy) | How fast does it keep one copy of a doubly-published feed? |
| [Failover](#failover) | What happens to delivery when a node is killed? |

## Key findings

- **Leader0** has the lowest real-time p99 of the replicated systems (9.8 ms), stays under 10 ms up
  to x5 with JSON and x10 with compact binary, leads saturation (1.37M msg/s) and deduplicated
  saturation (795k unique msg/s) with every message delivered in order, on 2.8 cores and 0.7 GiB
  across three nodes at the real-time rate. After a node is killed it publishes at a p99 of 2.3 s.
- **Kafka and Redpanda** deliver everything in order but sit at 12–76 ms p99 in the live sweeps;
  Kafka saturates at 1.03M msg/s, Redpanda at 926k.
- **Iggy** is close at the recorded rate (12.3 ms p99) but leaves tens of millions of messages
  undelivered at saturation.
- **NATS JetStream, RabbitMQ Streams, Valkey and Pulsar** fall seconds to minutes behind during the
  spike; JetStream and Pulsar also lose messages. **Core NATS** is fast at x1–x2 (about 11 ms at x5)
  but keeps no copy.

## Real-time load

The day's busiest 18 minutes (3 warm-up, 15 measured) at the recorded rate: 38.2 million messages,
38k msg/s on average with 84k msg/s peaks, to two subscribers. Latencies in ms unless marked.

![End-to-end latency by system](docs/img/replay-1x-latency.svg)

<details>
<summary>Table: latency by system</summary>

<!-- TABLE -->
| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, spike minutes | publish ack p99 | delivered |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| harness floor (no broker) | 0.08 | 0.32 | 1.30 | 7.38 | 0.27 | 0.26 | 0.13 | all, in order |
| Leader0 | 2.09 | 9.75 | 16.7 | 41.7 | 3.58 | 11.0 | 11.2 | all, in order |
| Apache Iggy | 4.21 | 12.3 | 21.7 | 118 | 9.60 | 12.5 | 11.6 | all, in order |
| Redpanda | 7.09 | 19.5 | 27.9 | 62.8 | 12.6 | 20.0 | 20.5 | all, in order |
| Apache Kafka | 16.4 | 34.2 | 46.4 | 106 | 31.1 | 34.8 | 33.4 | all, in order |
| QuestDB (1 node, 1 copy) | 36.5 | 492 | 881 | 2.0 s | 295 | 520 | 6.23 | all, in order |
| Valkey Streams | 2.75 | 1.8 s | 3.2 s | 3.6 s | 74.4 | 1.6 s | 1.9 s | all, in order |
| RabbitMQ Streams | 103 | 172.5 s | 183.1 s | 185.3 s | 126 | 60.6 s | 349 | all, in order |
| NATS JetStream, 512 MiB stream | 30.4 | 184.3 s | 231.1 s | 236.5 s | 17.5 | 155.2 s | 2.3 s | all, in order |
| NATS JetStream | 82.2 | 96.6 s | 127.2 s | 130.0 s | 20.4 | 122.9 s | 3.3 s | **4,078,205 missing** |
| Apache Pulsar | 101 | 600.3 s | 600.3 s | 600.3 s | 600.3 s | 422.6 s | 18.4 s | **6,475,516 missing**, 2,319 duplicates, 9,857,766 publishes failed |
<!-- /TABLE -->

</details>

- Every system except NATS JetStream (128 MiB cap) and Pulsar delivered every message to both
  subscribers in order; Valkey and RabbitMQ fell seconds to minutes behind during the spike.
- NATS JetStream with a 128 MiB stream cap lost 4.1 million messages to retention before a subscriber
  read them; with 512 MiB nothing was missing, but the subscribers fell minutes behind.
- Pulsar's client ran out of memory buffer: 9.9 million publishes failed and 6.5 million acknowledged
  messages were not delivered before the drain ended.

![p99 end-to-end latency per second, by system](docs/img/replay-1x-timeline.svg)

**CPU and memory at the same throughput.** In this run every system is offered the same 38.2 million
messages at the same rate (38k msg/s on average, 84k at peaks), so its cost compares like for like.
Broker CPU is the average over all of a system's containers (six cores between them) and per message
offered; memory is the peak resident memory of their processes, without page cache. Delivered msg/s
below 38k means the system fell behind.

![Broker CPU and peak memory at the same throughput, by system](docs/img/replay-1x-resources.svg)

<details>
<summary>Table: CPU and memory by system</summary>

<!-- TABLE-RES -->
| System | broker CPU (cores, of 6) | broker CPU per message (µs) | broker memory (RSS), peak | client CPU, busiest 10 s (cores) | delivered msg/s, average |
|---|---:|---:|---:|---:|---:|
| harness floor (no broker) | – | – | – | 0.70 | 38k |
| Valkey Streams | 2.63 | 69 | 7.5 GiB | 1.19 | 38k |
| Leader0 | 2.78 | 73 | 0.7 GiB | 2.12 | 38k |
| Redpanda | 2.97 | 78 | 5.5 GiB | 2.39 | 38k |
| Apache Kafka | 4.58 | 120 | 2.9 GiB | 2.54 | 38k |
| NATS JetStream | 5.22 | 137 | 3.6 GiB | 2.83 | 31k |
| NATS JetStream, 512 MiB stream | 5.23 | 137 | 3.0 GiB | 2.89 | 36k |
| Apache Iggy | 5.55 | 146 | 3.6 GiB | 2.77 | 38k |
| Apache Pulsar | 5.74 | 151 | 3.2 GiB | 3.42 ⚠ over budget | 16k |
| RabbitMQ Streams | 5.94 | 156 | 0.4 GiB | 3.54 | 36k |
| QuestDB (1 node, 1 copy) | 5.95 | 156 | 0.9 GiB | 2.30 | 38k |
<!-- /TABLE-RES -->

</details>

- Broker CPU near 6 cores means the system used its whole allocation; that is where Iggy, NATS
  JetStream, Pulsar, RabbitMQ and QuestDB sit at this rate.
- Valkey keeps every stream in memory and Redpanda reserves its memory up front, so their RSS is high
  regardless of load. Memory is the brokers' own processes only: before 2026-12-12 these figures also
  counted the benchmark client (about 2.3 GiB here).

## Multiples of the real-time load

The busiest minute before the spike at 1, 2, 5 and 10 times the recorded rate (one minute, after a
one-minute warm-up), two subscribers: e2e p99 in ms. **Bold** meets 10 ms with nothing lost and the
client within budget. Leader0 is the median of three runs (range in brackets), the others one run.
Raw results and SLA checks: `results/live/`.

**JSON, one topic per channel** (`json-split`, 46k msg/s at x1):

![p99 at x1 to x10, JSON, one topic per channel](docs/img/live-json-split.svg)

<details>
<summary>Table: JSON p99 (ms) by multiple</summary>

| System | x1 | x2 | x5 | x10 |
|---|---:|---:|---:|---:|
| Leader0 | **4.3** (4.2–4.8) | **4.8** (4.6–5.2) | **7.8** (7.4–8.4) | 31.2 (30.7–36.6) |
| Apache Kafka (acks=all) | 34.6 | 37.8 | 43.0 | 55.6 |
| Apache Kafka (acks=leader) | 18.8 | 20.4 | 23.8 | 39.6 |
| Redpanda | 16.1 | 21.5 | 37.0 | 76.0 |
| NATS JetStream | 700 | 58.9 s | 168.7 s | 438.6 s ⚠ defects |
| NATS Core (no persistence) | **1.5** | **2.0** | 11.3 | 2.0 s |
| Apache Pulsar | 90.1 s ⚠ defects | 100.3 s ⚠ defects | 139.9 s ⚠ defects | 223.1 s ⚠ defects |
| RabbitMQ Streams | 10.5 s | 35.0 s | 72.6 s | 72.8 s |
| Apache Iggy | 14.6 | 19.2 | 78.8 | 107 |
| Valkey Streams | 427 | 2.1 s | 58.5 s | 213.3 s |
| QuestDB (1 node, 1 copy) | 632 | 604 | 656 | 4.3 s |

</details>

**Compact binary, one topic** (`binary-unified`; QuestDB takes neither variant):

![p99 at x1 to x10, compact binary, one topic](docs/img/live-binary-unified.svg)

<details>
<summary>Table: compact binary p99 (ms) by multiple</summary>

| System | x1 | x2 | x5 | x10 |
|---|---:|---:|---:|---:|
| Leader0 | **3.7** (3.3–3.8) | **2.9** (2.9–3.2) | **3.4** (3.2–3.8) | **6.1** (5.8–6.2) |
| Apache Kafka (acks=all) | 28.7 | 31.6 | 33.1 | 42.6 |
| Apache Kafka (acks=leader) | 13.8 | 13.6 | 14.8 | 23.0 |
| Redpanda | 12.4 | 12.0 | 14.2 | 21.3 |
| NATS JetStream | 561 | 77.9 s | 133.8 s | 325.3 s |
| NATS Core (no persistence) | **1.8** | **2.2** | 10.7 | 345 |
| Apache Pulsar | 65.4 s ⚠ defects | 154.3 s ⚠ defects | 210.2 s ⚠ defects | 304.6 s ⚠ defects |
| RabbitMQ Streams | 261 | 395 | 28.9 s | 25.0 s |
| Apache Iggy | **7.2** | **8.2** | 13.3 | 76.5 |
| Valkey Streams | 200 | 502 | 46.2 s | 162.5 s |

</details>

NATS JetStream's x1 p99 varied from 0.16 to 17 s across equivalent runs.

## With 1 ms linger

The same sweep with producers waiting up to 1 ms to fill a batch: fewer, larger batches, at the cost
of up to 1 ms in latency (`results/durable/`, `*-1ms-*`).

![p99 at x1 to x10 with 1 ms linger, JSON, one topic per channel](docs/img/durable-1ms-json-split.svg)

![p99 at x1 to x10 with 1 ms linger, compact binary, one topic](docs/img/durable-1ms-binary-unified.svg)

## With 5 ms linger

The same with up to 5 ms (`results/durable/`, `*-5ms-*`), the default of Kafka's own Java client.

![p99 at x1 to x10 with 5 ms linger, JSON, one topic per channel](docs/img/durable-5ms-json-split.svg)

![p99 at x1 to x10 with 5 ms linger, compact binary, one topic](docs/img/durable-5ms-binary-unified.svg)

## A slow and a late subscriber

10 or 20 live subscribers at x1, alone and then beside one subscriber that takes 1 ms per message and
one that joins 90 s late and reads from the beginning (`results/fanout/`). Core NATS keeps no history
and is not run.

![Fanout, JSON, one topic per channel](docs/img/fanout-json-split.svg)

![Fanout, compact binary, one topic](docs/img/fanout-binary-unified.svg)

Leader0 is shown with polling. With push (`Follow`), the 1815d0d image's live subscribers stalled for up to
180 ms beside the slow reader (p99 16–80 ms); on the image with darkfiber#926 their p99 is 6–12 ms, on a par
with polling ([results/diagnostics/push-185ec57/](results/diagnostics/push-185ec57/README.md)).

## Saturation

Eight publishers send as fast as each system acknowledges, up to 200,000 messages in flight, for
5 minutes after a 1-minute warm-up; three runs per system. Latency here reflects the in-flight limit
and queueing, not the real-time load.

![Throughput at saturation](docs/img/saturate-throughput.svg)

<details>
<summary>Table: throughput, latency, CPU and memory at saturation</summary>

<!-- TABLE-SAT -->
| System | acknowledged msg/s, median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (cores) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| harness floor (no broker) | **1,446k** | 1 run | 305 | 1,384k | 8% | 1,446k | 34.3 | 56.8 | – | – | – | all, in order | 3.40 |
| Leader0 | **1,374k** | 1,320k–1,377k (3 runs) | 289 | 1,245k | 9% | 1,374k | 136 | 317 | 3.25 | 2.4 | 0.7 GiB | all, in order | 4.96 |
| Apache Iggy | **1,045k** | 951k–1,047k (3 runs) | 220 | 937k | 23% | 997k | 78.5 | 13.8 s | 4.89 | 4.7 | 3.9 GiB | **30,702,503 missing**, 15,777,507 publishes failed | 3.75 |
| Apache Kafka | **1,030k** | 1,027k–1,043k (3 runs) | 217 | 924k | 13% | 1,030k | 182 | 390 | 3.32 | 3.2 | 2.5 GiB | all, in order | 3.38 |
| Redpanda | **926k** | 925k–937k (3 runs) | 196 | 844k | 8% | 927k | 132 | 968 | 2.93 | 3.2 | 5.5 GiB | all, in order | 3.55 ⚠ over budget |
| RabbitMQ Streams | **830k** | 824k–832k (3 runs) | 175 | 766k | 8% | 584k | 7.5 s | 26.5 s | 5.76 | 6.9 | 0.8 GiB | **126,947,540 missing** | 5.58 |
| QuestDB (1 node, 1 copy) | **421k** | 414k–426k (3 runs) | 89 | 370k | 16% | 335k | 17.9 s | 102.0 s | 5.92 | 14.0 | 1.5 GiB | **12,717,025 missing** | 3.19 |
| Valkey Streams | **104k** | 103k–105k (3 runs) | 22 | – | 44% | 97k | 9.9 s | 20.2 s | 3.49 | 21.9 | 7.8 GiB | **3,810,366 missing**, 18,352,569 publishes failed | 1.61 |
| NATS JetStream | **76k** | 59k–90k (3 runs) | 16 | 66k | 27% | 60k | 821 | 150.3 s | 5.37 | 70.7 | 4.3 GiB | **8,725,510 missing** | 3.26 ⚠ over budget |
| Apache Pulsar | **40k** | 40k–46k (3 runs) | 9 | 34k | 20% | 16k | 14.0 s | 342.6 s | 5.87 | 146.2 | 3.1 GiB | **9,593,369 missing** | 2.83 |
<!-- /TABLE-SAT -->

</details>

- Leader0, Kafka and Redpanda delivered every acknowledged message in order in every run.
- Leader0's median was 1.35M msg/s in the previous run of the same image and 1.37M in this one;
  alternating images on one host showed such shifts are the host
  ([results/diagnostics/saturate-ab-1815d0d/](results/diagnostics/saturate-ab-1815d0d/)).
- Iggy, RabbitMQ, QuestDB, Valkey, NATS and Pulsar left millions to 127 million acknowledged
  messages undelivered when the 60 s drain ended. With backlogs that large this is mostly delivery
  falling behind, and can include records removed by retention, so it is not by itself proof of data
  loss. One Iggy run also failed 15.8 million publishes; Valkey rejected 16–18 million per run at its
  memory limit.
- With the previous harness the client itself limited rates above about 900k msg/s; the optimized
  harness alone reaches 1.45M msg/s (the floor row).

## Two feed handlers, one copy

Two independent feed handlers publish every event with the same deduplication id, and the system must
keep one copy. Rates are acknowledged copies divided by two.

![Unique events per second with two feed handlers](docs/img/saturate-dedup-throughput.svg)

<details>
<summary>Table: unique throughput, latency, CPU and memory</summary>

<!-- TABLE-DEDUP -->
| System | unique msg/s (copies acked / 2), median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (cores) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Leader0 | **795k** | 790k–797k (3 runs) | 90 | 714k | 13% | 795k | 74.3 | 183 | 1.88 | 2.4 | 1.5 GiB | all, in order | 4.94 |
| NATS JetStream | **37k** | 34k–37k (3 runs) | 5 | 31k | 51% | 29k | 1.6 s | 119.4 s | 5.22 | 141.6 | 7.1 GiB | **3,912,090 missing**, 4 out of order | 3.41 ⚠ over budget |
<!-- /TABLE-DEDUP -->

</details>

- Leader0 delivered every unique event once, in each publisher's order. About 6% of deliveries are out
  of order *across* the two publishers, which Leader0 does not promise; `check-integrity.py` reports it
  without failing it.
- NATS JetStream left 272k–3.9M acknowledged unique events unread per subscriber and reordered 4 in one
  run, so its rate is not clean deduplication throughput.
- Kafka and Redpanda deduplicate only a producer's own retries, so they are not in this test.

## Failover

One node of three killed (`docker kill`) 90 s into a 3-minute run of the busiest window, with two
subscribers (`scripts/failover-test.sh`, `results/failover/`). Valkey's run produced no result;
QuestDB is a single node.

Leader0 (resumable `read=tail` subscribers, Go client 9d0b065) delivered every message to both
subscribers in order; publish acknowledgement p99 over the run was 2.3 s, from the seconds after the
kill. With client db7b523 it was 241 s ([results/LEADER0-1815d0d-9d0b065.md](results/LEADER0-1815d0d-9d0b065.md)).

![Messages delivered per second around the kill, by system](docs/img/failover-delivery.svg)

## Why batch size matters

Kafka and Redpanda amortize produce requests over the records in a batch. In a separate local check at
1 ms linger, Kafka acknowledged 194k msg/s at 64 KiB and 497k at 1 MiB; Redpanda 399k and 659k.
[The audit and raw traces](results/batching-audit/README.md) document its limits.

## Setup

<details>
<summary>Host, client budget, producers, durability and versions</summary>

- **Host:** one 16-core VM. Three-node clusters get two dedicated cores per node (CPUs 0–5), with
  200 µs one-way delay between nodes; systems with another node count share those six cores.
  The benchmark client has eight dedicated cores (6–13).
- **Client budget:** a run whose client used 40% of its cores (75% for the optimized harness) in
  its busiest 10 s is flagged ⚠ client CPU and does not count as a pass.
- **Producers:** batching policy v3 ([docs/BATCHING.md](docs/BATCHING.md)): no linger, batches of up
  to 1 MiB or 4,096 records.
- **Durability differs:** Leader0 acknowledges once 2 of 3 nodes hold a batch (fsync within 100 ms);
  Kafka `acks=all` waits for all in-sync replicas; QuestDB is one node with one copy, not a
  replicated broker; Core NATS and Kafka `acks=leader` are not quorum-durable. See
  [docs/METHODOLOGY.md](docs/METHODOLOGY.md) for every system's configuration and client.
- **Versions and dates:** Leader0 on main at 1815d0d (`--threads 2`, Go client 9d0b065), Iggy,
  Core NATS, Kafka `acks=leader`, RabbitMQ and QuestDB were measured on 2026-12-12; Kafka (`acks=all`)
  and the harness floor on 2026-12-11/12, all with the optimized harness. Redpanda, NATS JetStream,
  Valkey and Pulsar were measured on 2026-12-06 to 12-08 with the previous harness (equivalent where
  the client was not the limit). Every result records its host, broker images and commands, and
  harness build.

This is one machine, not a substitute for dedicated hosts.

</details>

## Reproducing

```sh
export BROKER_CPUS=0-5 BENCH_CPUS=6-13 PIN_THREE_NODES=1 NETEM_US=200   # the layout above
scripts/run-all.sh replay-1x            # then saturate, saturate-dedup
scripts/market-matrix.sh live           # also durable, fanout; PAYLOAD=binary UNIFIED=1 for binary
scripts/failover-test.sh SYSTEM NODE
scripts/update-readme.sh replay-1x      # regenerate tables (also saturate, saturate-dedup) and charts
```

`MDBENCH_BIN` runs every point with one prebuilt harness; each result records it with the broker
images and commands ([docs/METHODOLOGY.md](docs/METHODOLOGY.md#running-it)). The scripts replace
results as they go: check each run's `failed`, subscriber counts and options before reading a summary.
Profiles and the rate sweeps: [docs/MARKET_MATRIX.md](docs/MARKET_MATRIX.md). Open work:
[docs/REMAINING_WORK.md](docs/REMAINING_WORK.md).
