# Market-data broker benchmark

How message brokers carry one day of Binance USDⓈ-M market data (50 symbols, trades,
book tickers and depth updates) from feed handlers to subscribers: the end-to-end latency
of the real-time load, the latency at fixed multiples of it, and how fast each system
takes messages when pushed as hard as possible. Every table here was measured under the
current producer settings (batching policy v3, [docs/BATCHING.md](docs/BATCHING.md)):
no linger, batches of up to 1 MiB or 4096 records, the client sending whatever has
accumulated as soon as the previous send allows. Leader0 (formerly Fibre) was measured on
2026-12-11 on main at ba97e82, with that image, the published Go client `db7b523` and two
threads per node (`--threads 2`), on the optimized harness; the other systems on 2026-12-06 to 12-08 with the
previous harness, which a paired check found equivalent for Leader0 and Kafka (it understated
Core NATS; see [results/LEADER0-691158c.md](results/LEADER0-691158c.md)).

**Leader0 at ba97e82:** against 691158c ([results/LEADER0-691158c.md](results/LEADER0-691158c.md)),
saturation rose from 1.09M–1.11M to 1.42M–1.46M msg/s and replay p99 fell from 14.8 to 9.4 ms,
with everything delivered in order; a slow and a late reader no longer slow polling subscribers.
Open: after a node failure, publishing with the db7b523 client falls to about 17k msg/s (ack
p99 241 s, nothing lost), and a slow push (`Follow`) subscriber holds back every live one.
[results/LEADER0-ba97e82.md](results/LEADER0-ba97e82.md) has the tables and the diagnostics.

Setup: one 16-core VM. Three-node clusters get two dedicated cores per node (CPUs 0-5),
with 200 µs one-way delay between nodes; systems with another node count share CPUs
0-5. The benchmark client has eight dedicated cores (6-13); a run whose busiest 10 s used
40% of them (3.2 cores) or more is flagged, since the client may then be the bottleneck
(75%, 6 cores, for runs of the optimized harness, which keeps its schedule well past 40%).
Durability differs: Leader0 acknowledges once 2 of 3 nodes hold a batch (fsync within
100 ms); Kafka `acks=all` waits for all in-sync replicas; QuestDB is a single node with
one copy, not a replicated broker. Batching scope, wire overhead and semantics differ by
driver ([docs/METHODOLOGY.md](docs/METHODOLOGY.md)). This is not a substitute for
dedicated hosts. Every result records the host (`host`) and the broker images (`broker_images`).

## Real-time load

The day's busiest 18 minutes (3 warm-up, 15 measured) replayed at the recorded rate:
38.2 million messages, averaging 38k msg/s with 84k msg/s peaks, to two subscribers.

<!-- TABLE -->
| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, spike minutes | publish ack p99 | delivered |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| harness floor (no broker) | 0.08 | 0.32 | 1.40 | 9.95 | 0.26 | 0.25 | 0.13 | all, in order |
| Leader0 | 2.04 | 9.37 | 16.4 | 44.2 | 3.65 | 9.82 | 10.8 | all, in order |
| Apache Iggy | 4.28 | 12.6 | 21.2 | 103 | 9.54 | 13.0 | 11.6 | all, in order |
| Redpanda | 7.09 | 19.5 | 27.9 | 62.8 | 12.6 | 20.0 | 20.5 | all, in order |
| Apache Kafka | 16.7 | 35.7 | 49.7 | 109 | 30.3 | 36.2 | 34.9 | all, in order |
| QuestDB (1 node, 1 copy) | 37.7 | 449 | 913 | 2.1 s | 338 | 469 | 6.42 | all, in order |
| Valkey Streams | 2.75 | 1.8 s | 3.2 s | 3.6 s | 74.4 | 1.6 s | 1.9 s | all, in order |
| NATS JetStream, 512 MiB stream | 30.4 | 184.3 s | 231.1 s | 236.5 s | 17.5 | 155.2 s | 2.3 s | all, in order |
| RabbitMQ Streams | 118 | 227.8 s | 240.4 s | 242.6 s | 110 | 178.5 s | 390 | all, in order |
| NATS JetStream | 82.2 | 96.6 s | 127.2 s | 130.0 s | 20.4 | 122.9 s | 3.3 s | **4,078,205 missing** |
| Apache Pulsar | 101 | 600.3 s | 600.3 s | 600.3 s | 600.3 s | 422.6 s | 18.4 s | **6,475,516 missing**, 2,319 duplicates, 9,857,766 publishes failed |
<!-- /TABLE -->

Iggy, Redpanda, Kafka, Leader0, QuestDB, Valkey and RabbitMQ delivered every message to
both subscribers in order with no publish failures; Valkey and RabbitMQ fell seconds to
minutes behind during the spike. The first NATS JetStream row ran with a 128 MiB stream
cap: retention removed 4.1 million messages before one subscriber read them. With a
512 MiB cap (the second NATS row) nothing was missing, but the subscribers still fell
minutes behind. Pulsar's client ran out of memory buffer (`ClientMemoryBufferIsFull`):
9.9 million publishes failed and 6.5 million acknowledged messages were not delivered
before the drain ended.

![End-to-end latency by system](docs/img/replay-1x-latency.svg)

Second by second, the p99 of each system through the warm-up, the calm minutes and the spike:

![p99 end-to-end latency per second, by system](docs/img/replay-1x-timeline.svg)

## Fixed multiples of the real-time load

The busiest minute before the spike (offset 9), replayed at 1, 2, 5 and 10 times the
recorded rate for one minute after a one-minute warm-up, with two subscribers: e2e p99
in ms. **Bold** meets 10 ms with no defects and the client within its CPU budget.
`json-split` sends JSON messages to one topic per channel; `binary-unified` sends a
compact binary encoding to one topic for all channels (QuestDB takes neither). Leader0's
points are the median of three runs (min–max in brackets), on the optimized harness; the others
are single runs.
NATS JetStream's x1 p99 varied from 0.16 to 17 s across equivalent runs.

json-split (46k msg/s at x1):

| System | x1 | x2 | x5 | x10 |
|---|---:|---:|---:|---:|
| Leader0 | **3.7** (3.5–3.9) | **4.1** (4.0–4.1) | **6.6** (6.4–7.6) | 29.4 (27.9–31.0) |
| Apache Kafka (acks=all) | 33.3 | 46.2 | 41.9 | 64.7 ⚠ client CPU |
| Apache Kafka (acks=leader) | 19.3 ⚠ client CPU | 23.8 ⚠ client CPU | 24.2 ⚠ client CPU | 33.7 ⚠ client CPU |
| Redpanda | 16.1 | 21.5 | 37.0 | 76.0 |
| NATS JetStream | 700 | 58.9 s | 168.7 s | 438.6 s ⚠ defects |
| NATS Core (no persistence) | **1.7** | **2.9** | 45.3 ⚠ client CPU | 23.3 s ⚠ client CPU |
| Apache Pulsar | 90.1 s ⚠ defects | 100.3 s ⚠ defects | 139.9 s ⚠ defects | 223.1 s ⚠ defects |
| RabbitMQ Streams | 8.8 s ⚠ client CPU | 28.0 s ⚠ client CPU | 72.5 s ⚠ client CPU | 73.0 s ⚠ client CPU |
| Apache Iggy | 14.8 | 23.9 | 18.9 ⚠ client CPU | 52.5 ⚠ client CPU |
| Valkey Streams | 427 | 2.1 s | 58.5 s | 213.3 s |
| QuestDB (1 node, 1 copy) | 493 | 505 | 823 | 6.6 s ⚠ client CPU |

![p99 at x1 to x10, JSON, one topic per channel](docs/img/live-json-split.svg)

binary-unified:

| System | x1 | x2 | x5 | x10 |
|---|---:|---:|---:|---:|
| Leader0 | **3.6** (3.3–3.6) | **3.2** (2.9–3.2) | **3.7** (3.5–4.2) | **5.8** (5.7–6.8) |
| Apache Kafka (acks=all) | 29.7 | 28.8 | 33.3 | 37.6 ⚠ client CPU |
| Apache Kafka (acks=leader) | 12.4 ⚠ client CPU | 25.7 ⚠ client CPU | 18.6 ⚠ client CPU | 31.3 ⚠ client CPU |
| Redpanda | 12.4 | 12.0 | 14.2 | 21.3 |
| NATS JetStream | 561 | 77.9 s | 133.8 s | 325.3 s |
| NATS Core (no persistence) | **2.0** | **2.4** | 34.0 | 15.0 s ⚠ client CPU |
| Apache Pulsar | 65.4 s ⚠ defects | 154.3 s ⚠ defects | 210.2 s ⚠ defects | 304.6 s ⚠ defects |
| RabbitMQ Streams | 286 | 537 ⚠ client CPU | 27.7 s ⚠ client CPU | 33.5 s ⚠ client CPU |
| Apache Iggy | **8.4** | **9.1** | 65.2 | 52.2 ⚠ client CPU |
| Valkey Streams | 200 | 502 | 46.2 s | 162.5 s |

![p99 at x1 to x10, compact binary, one topic](docs/img/live-binary-unified.svg)

Raw results and SLA checks are in `results/live/`.

## With 1 ms and 5 ms linger

The same sweep with producers waiting up to 1 ms or 5 ms to fill a batch (`results/durable/`):
fewer, larger batches, at the cost of up to the linger in latency.

![p99 at x1 to x10 with 1 ms and 5 ms linger, JSON, one topic per channel](docs/img/durable-json-split.svg)

![p99 at x1 to x10 with 1 ms and 5 ms linger, compact binary, one topic](docs/img/durable-binary-unified.svg)

## A slow and a late subscriber

10 or 20 live subscribers at x1, alone and then beside one subscriber that takes 1 ms per
message and one that starts 90 s late from the beginning of the streams
(`results/fanout/`): how much a reader that falls behind, or one catching up from history,
costs the live ones. Core NATS keeps no history and is not run.

![Fanout, JSON, one topic per channel](docs/img/fanout-json-split.svg)

![Fanout, compact binary, one topic](docs/img/fanout-binary-unified.svg)

## Saturation

Eight publishers send as fast as each system acknowledges, up to 200,000 messages in
flight, for 5 minutes after a 1-minute warm-up; three runs per system. Latency here
reflects the in-flight limit and queueing, not the real-time load.

<!-- TABLE-SAT -->
| System | acknowledged msg/s, median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (cores) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Leader0 | **1,452k** | 1,421k–1,460k (3 runs) | 306 | 1,316k | 9% | 1,452k | 114 | 283 | 3.11 | 2.1 | 3.0 GiB | all, in order | 5.19 |
| harness floor (no broker) | **1,313k** | 1 run | 277 | 1,252k | 9% | 1,313k | 25.6 | 59.7 | – | – | – | all, in order | 3.56 ⚠ over budget |
| Apache Kafka | **1,018k** | 989k–1,023k (3 runs) | 215 | 928k | 11% | 1,018k | 182 | 404 | 3.39 | 3.3 | 5.0 GiB | all, in order | 3.75 ⚠ over budget |
| Apache Iggy | **1,017k** | 858k–1,019k (3 runs) | 215 | 913k | 14% | 923k | 74.6 | 13.6 s | 5.12 | 5.0 | 7.6 GiB | **37,152,302 missing**, 49,669,658 publishes failed | 4.13 ⚠ over budget |
| Redpanda | **926k** | 925k–937k (3 runs) | 196 | 844k | 8% | 927k | 132 | 968 | 2.93 | 3.2 | 7.9 GiB | all, in order | 3.55 ⚠ over budget |
| RabbitMQ Streams | **856k** | 856k–859k (3 runs) | 180 | 798k | 7% | 469k | 6.0 s | 26.9 s | 5.77 | 6.7 | 3.2 GiB | **133,112,468 missing** | 5.50 ⚠ over budget |
| QuestDB (1 node, 1 copy) | **419k** | 408k–419k (3 runs) | 88 | 361k | 15% | 320k | 26.5 s | 122.4 s | 5.92 | 14.1 | 4.0 GiB | **16,677,139 missing** | 3.38 ⚠ over budget |
| Valkey Streams | **104k** | 103k–105k (3 runs) | 22 | – | 44% | 97k | 9.9 s | 20.2 s | 3.49 | 21.9 | 10.1 GiB | **3,810,366 missing**, 18,352,569 publishes failed | 1.61 |
| NATS JetStream | **76k** | 59k–90k (3 runs) | 16 | 66k | 27% | 60k | 821 | 150.3 s | 5.37 | 70.7 | 6.7 GiB | **8,725,510 missing** | 3.26 ⚠ over budget |
| Apache Pulsar | **40k** | 40k–46k (3 runs) | 9 | 34k | 20% | 16k | 14.0 s | 342.6 s | 5.87 | 146.2 | 5.3 GiB | **9,593,369 missing** | 2.83 |
<!-- /TABLE-SAT -->

Kafka and Redpanda delivered every acknowledged message in order in all three runs.
Leader0 also delivered every acknowledged message in order in all three runs, at
1.42M–1.46M msg/s; that is above the harness floor row, which was measured with the previous
harness and is due for a rerun.
In every run of Iggy, RabbitMQ, QuestDB, Valkey, NATS and Pulsar, subscribers had
not received tens of thousands to 133 million acknowledged messages when the 60 s drain
ended; with a backlog that large this is mostly delivery falling behind, and can include
records removed by retention, so it is not by itself proof of broker data loss. One Iggy
run also failed 49.7 million publishes ("failed to open segment file"), and Valkey
rejected 16–18 million per run once it reached its memory limit. The client's busiest
10 s exceeds the 3.2-core budget for most systems, including the harness floor: at these
rates the client's own CPU limits throughput, so rates above about 900k msg/s compare
the client more than the brokers.

![Throughput at saturation](docs/img/saturate-throughput.svg)

## Two feed handlers, one copy

Two independent feed handlers publish each event using the same deduplication ID.
Rates divide acknowledged copies by two and are meaningful as unique throughput
only when both copies succeed and the deduplication checks pass.

<!-- TABLE-DEDUP -->
| System | unique msg/s (copies acked / 2), median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (cores) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Leader0 | **832k** | 827k–838k (3 runs) | 94 | 752k | 11% | 832k | 68.7 | 170 | 1.81 | 2.2 | 3.8 GiB | all, in order | 5.13 |
| NATS JetStream | **37k** | 34k–37k (3 runs) | 5 | 31k | 51% | 29k | 1.6 s | 119.4 s | 5.22 | 141.6 | 9.5 GiB | **3,912,090 missing**, 4 out of order | 3.41 ⚠ over budget |
<!-- /TABLE-DEDUP -->

Leader0 delivered every unique event once, in each publisher's order, in all three runs.
About 6% of deliveries (0.02–0.05% with one thread per node, at 691158c) are out of order across the two publishers: Leader0 orders a plain
stream per writer log and does not promise an order across writers, so
`check-integrity.py` reports that count without failing it. NATS JetStream (measured
2026-12-07) left 272,478–3,912,090 acknowledged unique events unread per subscriber
and reordered 4 in one run; its rates are not clean deduplication throughput.

![Unique events per second with two feed handlers](docs/img/saturate-dedup-throughput.svg)

## Failover

One node of three killed (`docker kill`) 90 s into a 3-minute run of the busiest window,
with two subscribers (`scripts/failover-test.sh`, `results/failover/`). Valkey and QuestDB
are not run (Valkey's run produced no result; QuestDB is a single node).

![Messages delivered per second around the kill, by system](docs/img/failover-delivery.svg)

## Why batch size matters

Kafka and Redpanda amortize produce requests over the records in a batch. In a
separate controlled local sensitivity check at 1 ms linger, Kafka acknowledged 194k msg/s
at 64 KiB and 497k at 1 MiB; Redpanda 399k and 659k respectively. These short
checks differ from the full runs above; [the audit and raw traces](results/batching-audit/README.md)
document their limits and reproduction commands.

## Reproducing

`scripts/run-all.sh replay-1x`, then `saturate` and `saturate-dedup`, fill the tables
above; `scripts/market-matrix.sh live|durable|fanout` runs the rate sweeps and
`scripts/failover-test.sh SYSTEM NODE` the failover; `scripts/charts.py` redraws the sweep,
fanout, deduplication and failover charts from `results/`.
The scripts replace results and charts as they go; inspect each run's `failed`,
subscriber counts and options before interpreting a summary.
