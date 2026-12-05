# Market-data broker benchmark

This benchmark replays 18 minutes of calibrated crypto-futures market data across
50 symbols, then measures each system at saturation. The default producer policy
is **1 ms linger and 64 KiB batch target**, without compression. Kafka and Redpanda
use the same franz-go producer; other clients apply the common collector or their
native settings. NATS collects on the same window and size before individually
acknowledged JetStream publishes. Protocol overhead, batch scope, pipelining and
durability differ; see [batching](docs/BATCHING.md) and [methodology](docs/METHODOLOGY.md).

These are the December 5 normalized reruns. Each replay uses 3 minutes warm-up
and 15 measured minutes; saturation has three runs of 1 minute warm-up and 5
measured minutes, with two subscribers, eight publishers, and at most 200,000
unacknowledged messages. Broker containers share 3 CPU cores for replay and 2 for
saturation; the client gets 1 and 2 respectively. QuestDB is a single-node,
single-copy comparison. Full results and resource samples are in `results/`.

**Interpretation:** Kafka and Redpanda's replay retention was reduced during the
run after the first attempt filled the disk: 32 MiB per partition and 8 MiB
segments, approximately 12 and 2 minutes into their respective replays. All
replay subscribers nevertheless received all acknowledged messages. Other replay
systems used their normal retention. Saturation retention is capped by system;
unread records can be removed or remain unread when the drain deadline expires.
The numbers describe this machine and run, not a universal ranking.

## Real-time load

<!-- TABLE -->
| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, spike minutes | publish ack p99 | delivered |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| harness floor (no broker) | 0.08 | 0.29 | 1.60 | 10.0 | 0.23 | 0.28 | 0.14 | all, in order |
| Redpanda | 5.22 | 18.8 | 39.8 | 769 | 8.77 | 20.0 | 17.9 | all, in order |
| Fibre | 4.02 | 24.8 | 43.7 | 157 | 3.94 | 27.1 | 38.1 | all, in order |
| Apache Iggy | 8.29 | 30.4 | 55.6 | 687 | 20.5 | 31.2 | 27.8 | all, in order |
| Apache Kafka | 21.4 | 64.9 | 113 | 402 | 34.4 | 58.6 | 62.9 | all, in order |
| QuestDB (1 node, 1 copy) | 45.9 | 215 | 528 | 1.0 s | 142 | 221 | 40.0 | all, in order |
| Apache Pulsar | 38.4 | 381 | 606 | 773 | 89.0 | 373 | 364 | all, in order |
| Valkey Streams | 14.8 | 5.7 s | 6.5 s | 6.7 s | 24.4 | 5.2 s | 5.7 s | all, in order |
| NATS JetStream | 99.5 | 17.1 s | 28.5 s | 31.4 s | 27.9 | 2.7 s | 1.4 s | all, in order |
| RabbitMQ Streams | 51.9 s | 264.0 s | 272.4 s | 274.2 s | 281 | 218.6 s | 91.6 | all, in order |
<!-- /TABLE -->

All systems delivered all 38,199,802 messages to both subscribers without
publish failures, duplicates, or reordering. RabbitMQ's subscriber fell minutes
behind during the spike. The NATS producer's 1 ms collection window groups
submissions but JetStream still handles individual publishes and acknowledgments.

![End-to-end latency by system](docs/img/replay-1x-latency.svg)

## Saturation

<!-- TABLE-SAT -->
| System | acknowledged msg/s, median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (of 2) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| harness floor (no broker) | **1,071k** | 1 run | 217 | 955k | 13% | 1,071k | 1.49 | 50.2 | – | – | – | all, in order | 1.94 |
| Redpanda | **427k** | 420k–433k (3 runs) | 86 | 384k | 10% | 427k | 67.1 | 5.2 s | 1.87 | 4.4 | 7.8 GiB | all, in order | 1.64 |
| Fibre | **383k** | 381k–384k (3 runs) | 78 | 333k | 10% | 383k | 45.1 | 1.6 s | 1.21 | 3.2 | 2.9 GiB | all, in order | 1.26 |
| RabbitMQ Streams | **320k** | 319k–326k (3 runs) | 65 | 291k | 10% | 152k | 21.7 s | 81.9 s | 1.99 | 6.2 | 2.9 GiB | **58,860,826 missing** | 1.72 |
| Apache Iggy | **307k** | 302k–307k (3 runs) | 62 | 268k | 11% | 307k | 36.6 | 781 | 1.98 | 6.4 | 6.6 GiB | all, in order | 1.49 |
| Apache Kafka | **297k** | 295k–303k (3 runs) | 61 | 134k | 27% | 297k | 102 | 7.4 s | 1.94 | 6.5 | 5.2 GiB | all, in order | 1.56 |
| Apache Pulsar | **136k** | 134k–141k (3 runs) | 28 | 116k | 20% | 146k | 561 | 50.4 s | 1.57 | 11.6 | 5.3 GiB | **131 missing**, 267,624 duplicates | 2.00 ⚠ saturated |
| QuestDB (1 node, 1 copy) | **69k** | 69k–70k (3 runs) | 15 | 52k | 20% | 69k | 114 | 6.8 s | 1.99 | 28.6 | 3.4 GiB | all, in order | 0.85 |
| NATS JetStream | **48k** | 45k–49k (3 runs) | 10 | 44k | 35% | 40k | 1.1 s | 209.1 s | 1.99 | 41.1 | 6.1 GiB | **3,717,354 missing**, 2 publishes failed | 0.95 |
| Valkey Streams | **48k** | 47k–49k (3 runs) | 10 | 29k | 36% | 48k | 92.6 | 11.2 s | 1.98 | 41.1 | 7.2 GiB | all, in order | 0.60 |
<!-- /TABLE-SAT -->

Redpanda, Fibre, Iggy and Kafka delivered every acknowledged message in order in
all three runs. RabbitMQ subscribers missed up to 58.9 million messages; NATS
subscribers missed up to 3.7 million, and two NATS runs had 1 and 2 publish
failures respectively (client async pending limit). Pulsar's client saturated
its two CPU cores; one run missed 131 messages at one subscriber, and all three
runs delivered duplicates. Missing counts mean not received before the drain
ended and can include records removed by retention. They are not necessarily
proof of broker data loss.

![Throughput at saturation](docs/img/saturate-throughput.svg)

## Two feed handlers, one copy

Two independent feed handlers publish each event using the same deduplication ID.
Rates divide acknowledged copies by two and are meaningful as unique throughput
only when both copies succeed and the deduplication checks pass.

<!-- TABLE-DEDUP -->
| System | unique msg/s (copies acked / 2), median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (of 2) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Fibre | **203k** | 201k–209k (3 runs) | 41 | 186k | 11% | 203k | 80.3 | 2.2 s | 1.24 | 6.1 | 4.2 GiB | 3,335,906 out of order | 1.53 |
| NATS JetStream | **24k** | 24k–25k (3 runs) | 6 | 19k | 42% | 17k | 2.2 s | 217.8 s | 1.99 | 81.9 | 9.4 GiB | **966,331 missing**, 10 out of order, 85 publishes failed | 1.14 |
<!-- /TABLE-DEDUP -->

Fibre delivered no duplicate or missing events, but both subscribers observed
3,155,748–3,335,906 out-of-order events per run. NATS left 211,603–966,331
acknowledged unique events unread per subscriber across the runs; two runs had
85 and 3 publish failures, and recorded 10 and 2 reordered events respectively.
The NATS rates are not clean deduplication throughput results because some copies
failed and subscribers fell behind.

## Why batch size matters

Kafka and Redpanda originally already shared 1 ms linger and 1 MiB batches. In a
separate controlled local sensitivity check, Kafka acknowledged 194k msg/s at
64 KiB and 497k at 1 MiB; Redpanda acknowledged 399k and 659k respectively.
The larger batches amortize produce requests over more records. These short
checks differ from the full runs above; [the audit and raw traces](results/batching-audit/README.md)
document their limits and reproduction commands.

Run the complete matrix with `scripts/run-all.sh replay-1x`, then `saturate` and
`saturate-dedup`. The scripts replace results and charts as they go; inspect each
run's `failed`, subscriber counts and options before interpreting a summary.
