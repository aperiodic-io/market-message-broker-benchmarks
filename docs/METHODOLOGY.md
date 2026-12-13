# Methodology

**Historical methodology:** the published December 5 results use the earlier
1 ms / 64 KiB policy. The revised branch defaults to zero linger / 1 MiB, uses
asynchronous NATS, and offers a separate windowed rate sweep; it has not yet been
fully rerun. The earlier claims below describe those historical runs.

## What is measured

**End-to-end latency** of every message: from the time it was *meant* to be published to the
time a subscriber has it. The generator schedules each message at its exchange time; the
publisher hands it to the client library at that time, and the latency clock starts at the
scheduled time, not at the moment the client got round to sending it. A broker that pushes
back (a full buffer, a slow ack that stalls the pipeline) makes the following messages late,
and that lateness is in the numbers. This is an open-loop test: the market does not slow
down when the broker does. (A closed-loop test, which waits for the broker before sending
more, hides exactly the stalls that matter — "coordinated omission".)

Also measured:

- **Publish ack latency**: scheduled time to the broker's acknowledgement (the durable point
  of each system, below). The Leader0 driver collects acks with the client's non-blocking
  `Reap`, so they are timed when they arrive.
- **Delivery**: every subscriber tracks every (symbol, channel, sequence) in a bitmap, so
  missing, duplicated and out-of-order messages are counted exactly. A message is "out of
  order" if it arrives after a later message of the same symbol and channel.
- **Resources**: CPU, memory and disk writes of every broker container, from its cgroup, once
  a second, over the measured window.
- **The busiest minute**: p99 over the minute with the most scheduled messages (the spike).

Latencies are recorded in HdrHistograms (1 µs to 10 minutes, 3 significant digits) and
merged across subscribers.

## The workload

### Source data

The generator models **Binance USD-M futures on 10 October 2025, 21:02–21:20 UTC**, a day and
window chosen because the window opens quietly and trade counts then jump 3–4× within a minute
at 21:12 and stay there: a hypothetical feed spike with realistic shape. The calibration data
is public (Binance Vision and Tardis.dev); only the derived profile ships here. The **50 most
traded symbols** of the day are generated (ETHUSDT, BTCUSDT, SOLUSDT ... EIGENUSDT).

The profile (`profiles/binance-usdm-2025-10-10.json`) is built by `calibrate/calibrate.py`
from public data only:

| What | Source | Used for |
|---|---|---|
| 1-minute klines of 50 symbols | Binance Vision | trades per symbol per minute, and the open/high/low/close path prices follow |
| raw trades of BTC, ETH, SOL, DOGE in the window | Binance Vision | fills per taker order, 100 ms burst intensity and its correlation across symbols, trade notionals |
| `@bookTicker` (real-time best bid/offer) and trades of the same 4 symbols on 5 March 2024 | Binance Vision | BBO updates per trade (2.3), spreads. The files stop in early 2024; 5 March 2024 was also a volatile day (a new high, then a 10% drop) |
| `incremental_book_L2` of BTC and ETH, 1 October 2025 | Tardis.dev free sample | L2 cadence (~19 messages/s per symbol), levels per message, distance of changed levels from the touch, share of deletes |

### Model

For every symbol, every 100 ms:

- **Trades.** Taker orders arrive as a Poisson process whose rate is the minute's trade count
  from the klines, modulated by a lognormal burst factor per 100 ms. The burst factor of a
  symbol is a mix of a market-wide factor shared by every symbol and its own noise, with the
  log-sd and correlation measured from the raw trades by the method of moments (which
  separates real burstiness from the Poisson noise of small counts). Each taker order fills
  against one or more makers, drawn from the measured distribution (mean 4.7 fills): one
  trade message per fill, all at the same exchange millisecond, as Binance's `@trade`
  stream publishes them.
- **Quotes** (`@bookTicker`): 2.3 BBO updates per trade, with the same burst factor.
- **L2** (`@depth` diffs): Binance publishes a symbol's book changes in batches at a fixed
  cadence, so L2 messages are evenly spaced (~19/s per active symbol, each symbol with its
  own phase). The number of levels in a message follows the measured distribution (mean
  ~50), scaled by the square root of the symbol's activity against the calibration sample's,
  between 0.5× and 4×.
- **Prices** follow each minute's open → high/low → low/high → close at the symbol's tick
  size; trades print at the bid or ask; quantities are lognormal notionals at the symbol's
  quantity step.

Messages are Binance-format JSON (trade ~150 B, bookTicker ~170 B, depthUpdate 0.3–10 KB), with
a 24-byte binary header in front (scheduled time, sequence number, symbol, channel). The
generator is deterministic for a seed. `go run ./cmd/mdgen` prints what it generates
against the source, with sample messages.

### Topology

One topic per channel (`md.trades`, `md.quotes`, `md.l2`), each with **6 partitions**; a
symbol always maps to the same partition, which keeps its messages in order. (Systems
without partitions map this onto their own unit: NATS and RabbitMQ get a stream per
partition, Valkey a stream key per partition; Leader0 has no partitions and uses one stream
per channel with one writer log per publisher, which keeps each symbol in order the same way;
QuestDB uses one table per channel.)

**4 publishers** (feed handlers), each owning a slice of the symbols and publishing all three
channels for them over its own client connection(s). **2 subscribers**, each reading every
partition of every topic from the start (a strategy engine and a recorder, say).

### Durability: the same class for everyone

Every system replicates each message to **3 nodes** and acknowledges once **2** hold it
(Kafka: `acks=all` waits for every in-sync replica, so all 3 while healthy, a slightly
stronger condition), and none fsyncs before acknowledging: durability rests on replication,
with the disk written behind. That is Kafka's default, and how most market-data pipelines run.

| System | Configuration |
|---|---|
| Leader0 | `target_copies: 3` (acks at 2), write caching `flush_delay_ms: 100`, 256 MiB segments; `serve --threads 2` (the multi-thread runtime, two workers per node, since ba97e82; the container's command is recorded in `broker_commands`) |
| Kafka | RF 3, `min.insync.replicas=2`, `acks=all`, no `log.flush.*` |
| Redpanda | RF 3 (Raft majority), `write_caching_default=true` |
| NATS JetStream | R3 file streams (Raft quorum), default `sync_interval` (2 min) |
| Pulsar | ensemble 3, write quorum 3, ack quorum 2, bookie `journalSyncData=false`; ledgers roll every 20k entries and bookie GC runs every minute so acknowledged data is reclaimed during the run (the first attempt filled the VM's disk), and the bookies' disk-full threshold is set by the space actually left |
| RabbitMQ Streams | 3 replicas, publish confirmed by a majority; streams never fsync per message |
| Iggy | 0.10.1-edge.2, the newest build (a pre-release; its Go SDK from the same tag). VSR cluster, replication factor 3, durability `replicated` (quorum commit, no storage barrier); retention 1.5 GB per topic in 64 MB segments (three copies of the whole replay do not fit the VM's disk); memory budgets sized for a 3 GB node: journals 1 GiB (the default is 8 GiB per node, which is what OOM-killed 0.10.0 here twice), memory pool 512 MiB, WAL budget 128 MiB per partition, served-transfer and repair caches 256 MiB (`systems/iggy/make-config.py`) |
| Valkey | primary + 2 replicas, `WAIT 1` after each pipelined batch (2 copies in memory), AOF `everysec` |
| QuestDB | **one node, one copy** (open-source QuestDB has no replication); WAL tables, commit mode `nosync`. It gets the 3 cores and 9 GB the others' three nodes share |

### Clients

Each driver uses the system's Go client without compression. Batching policy v3 is the default for
every producer that can batch: no linger (send what has accumulated as soon as the previous send
allows), batches of up to 1 MiB or 4,096 records; the durable sweeps add 1 ms and 5 ms linger.
The options are validated before broker access and written to every new result. The SDKs
for Kafka/Redpanda and Pulsar apply the policy natively; Leader0, Iggy, RabbitMQ, Valkey and
QuestDB and NATS use a common adapter collector. NATS then publishes individual
messages because its API has no corresponding multi-record batch operation. [Batching details and caveats](BATCHING.md).

The December 5 tables use this corrected policy. Earlier results used different
limits and batching behavior; see the audit for historical comparisons. Kafka
and Redpanda had their replay retention lowered during the run due to disk pressure,
as documented in the README.

| System | Client | Publish | Subscribe |
|---|---|---|---|
| Leader0 | Leader0's public Go client, `github.com/aperiodic-io/leader0/clients/go` (9d0b065 for the current results, db7b523 before 2026-12-12; `go.mod` has the pinned commit) | per (publisher, stream) producer: batches by the common policy, up to 8 in flight, acks taken with `Reap`/`Oldest` without blocking | live feed (`Follow`) of the 3 streams by default; `-opt read=poll` (a `Consumer` per stream, or per subscriber with `-opt poll=per-subscriber`), `read=push` (`Follow`, with `Tail` from the start for the late subscriber) or `read=tail` (a `Tail` per stream that resumes from its cursor on another node; used for failover) |
| Kafka, Redpanda | franz-go 1.22 | async `Produce`, linger 1 ms, idempotent | direct assignment of all partitions |
| NATS | nats.go 1.56 `jetstream` | common collector, then individual `PublishAsync` calls, up to 16k pending | ordered consumer per stream |
| Pulsar | pulsar-client-go 0.21 | `SendAsync`, batching with 1 ms max delay | exclusive subscription per subscriber, acks grouped |
| RabbitMQ | rabbitmq-stream-go-client 1.10 | `BatchSend`, common collector, confirms | consumer per stream from the first offset |
| Iggy | iggy/foreign/go 0.10 | per (publisher, partition) lane, common collector then `SendMessages` | long poll per partition |
| Valkey | valkey-go 1.0 | pipelined `XADD`s + `WAIT 1`, one batch in flight per publisher | `XREAD BLOCK` over all keys |
| QuestDB | go-questdb-client 4.3 (ILP over HTTP), pgx 5 | what arrives within 1 ms as one HTTP request per publisher, acked once committed to the WAL | per table, SQL queries for the rows past each publisher's last sequence number (no subscriptions in QuestDB) |

`internal/drivers/*.go` has each in full; every choice above is commented there.

## The saturation scenario

The real-time load asks what a system feels like at the market's own rate. The saturation scenario asks
how much it can take: the same messages (the real-time load's 38.2 million, looped with fresh sequence
numbers so every message stays unique), the same topics and two subscribers, but sent **as fast
as the system takes them**.

- **Repeated, long runs.** Each system runs **3 times**, each 1 minute of warm-up and **5
  measured minutes** (the harness floor once). The
  tables show the median run and the range across runs, and two steadiness figures from the
  per-second acknowledgements: the **sustained floor**, the 5th percentile of 10-second
  windows (a system that stalls for a few seconds shows a low one), and the coefficient of
  variation per second.
- **Back-pressure sets the pace.** **8 publishers** send whenever there is room for more, with up
  to **200,000 messages unacknowledged**. A system's throughput is the rate at which it
  acknowledges (durably, in the same durability class as the real-time load) and delivers. Kafka's
  throughput was the same with 100,000 and 200,000 outstanding; Leader0's rose with the window
  (latency-bound), and 200,000 is where its gains flattened.
- **The client must not be the limit.** The client and the system get the same cores as in the
  real-time load (below): 8 for the client, two per node for a three-node cluster. On its own the
  client delivers 1.45 million msg/s (the optimized harness; 1.31 million before), and
  at saturation it records latency for one message in eight (chosen by sequence number) while
  counting every message and checking every message for loss, duplication and order. Each result
  records the client's CPU; a saturated client is flagged.
- **Leader0 runs as in every other scenario:** `--threads 2` per node and its Go client's
  non-blocking acknowledgement API (`Reap`, `Oldest`, `Reaped`), so that the driver learns of
  each ack without blocking on `Sync`.
- **Retention is capped** so that minutes at full speed fit the disk: Kafka and Redpanda 128 MB
  per partition (32 MB segments; Kafka checks retention every 10 s and deletes removed segments
  after 1 s), NATS 128 MB per stream, RabbitMQ 128 MB per stream, Leader0 its usual 4 GB per node,
  Pulsar deletes what every subscription has acknowledged, Valkey trims each stream to 200k
  entries in memory. A subscriber that falls more than that far behind loses messages, and the
  tables show it. Market-data pipelines keep short, byte-capped retention too.
- **The disk** sustains about 0.5 GB/s with `fdatasync` (1.1 GB/s direct); three copies of
  600k msg/s are about 0.4 GB/s, so near the top every system also competes for it.
- **Memory**: the results record both the containers' memory less inactive page cache (what
  `docker stats` shows) and their processes' resident memory without page cache (RSS); the
  saturation tables show RSS.

### Duplicated feed handlers

Trading systems often run two feed handlers on the same exchange feed (A/B redundancy) and rely
on deduplication downstream. In this variant every message is published by **two independent
sets of publishers** with the same dedup id (its symbol, channel and sequence number), and the
system must keep one copy: **NATS JetStream** (`Nats-Msg-Id`, a 2-minute duplicate window) and
**Leader0** (dedup ids, `dedup_window_ms` 2 minutes). Kafka's idempotent producer and Redpanda
deduplicate only a producer's own retries, not copies from another producer, so they are not in
this variant. The subscribers count any copy that slips through as a duplicate; throughput is
reported as unique messages per second (copies acknowledged ÷ 2). JetStream answers a copy that
arrives while the other feed's copy is still being replicated with error 10158 ("duplicate
message id is in process"); the stream holds the message once, so the driver counts it as
deduplicated rather than failed (a copy arriving after the first committed is acknowledged with
`Duplicate` set). Each feed has its own 8 publishers (connections); the pacer hands every message
to one publisher of each feed back to back, under one shared window, so the two copies race to
the cluster over separate connections and either may arrive first.

## The machine

One 16-core VM (Linux 6.8, Docker, overlayfs on a virtual disk). The system under test gets CPUs
0–5: a three-node cluster has two dedicated cores per node (`PIN_THREE_NODES=1`), and systems
with another number of containers share the six (Pulsar runs seven JVMs on them, QuestDB one
node). The benchmark client (generator, publishers, subscribers) runs in its own container on
CPUs 6–13. Each node is capped at 3 GB of memory (QuestDB's single node 9 GB). `tc netem` adds
200 µs one way between broker containers (`NETEM_US`), so every replicated write pays a 0.4 ms
round trip; the client's own traffic to the brokers is not delayed.

The client's own floor is measured as a system of its own: `-system null` delivers in process,
with no broker, through the same generator, pacer and recorders (the first row of the results).

The client is never allowed to be the bottleneck, or every system would look slow: each
result records the client container's CPU, average and busiest 10 seconds, and the report flags
a run whose busiest 10 s used 40% or more of the client's cores (3.2 of 8), or 75% (6 cores) for
results of the optimized harness, which keeps its schedule well past 40%
(`scripts/cpu_budget.py`). A flagged point is not counted as a pass.

How the client keeps its own cost and jitter down:

- The messages of a scenario are generated once, before the clock starts, into a file every
  run of that scenario plays back (byte-identical input for every system; reading it back costs
  a fraction of generating it).
- One pacer thread hands every message to its publisher at its scheduled time. It sleeps with
  a raw `nanosleep` (Go's timers wake up to 1 ms late) on its own OS thread at nice -20, does not
  sleep for gaps under 50 µs, and stamps a message sent early with its actual send time, so
  sending early never flatters a system.
- The garbage collector runs only near a memory limit (scheduled collections made the pacer late).
- Every timestamp (send stamp, acknowledgement, each subscriber's receive) is one read of the
  monotonic clock, offset to read as unix nanoseconds: half the cost of `time.Now` on the KVM
  host, and immune to wall-clock steps or slews during a run.
- Each subscriber's recorder is split by symbol into 8 independently locked leaves (subscriber
  zero's per-second timeline included: small per-leaf histograms of 1/32 resolution, merged at
  the end), so a driver delivering from several goroutines does not queue on one lock, and the
  receive time is read before any lock.
- The cache file is read in 4 MiB chunks that the payloads are sliced from (one copy, one
  allocation per ~10,000 messages), its pages are dropped from the page cache as they are read
  (they would fill the client container to its memory limit, where the kernel reclaims in the
  harness's threads).

## Running it

`scripts/run.sh <system>` starts the system, runs the benchmark in a container next to it,
writes `results/<label>.json` (all the numbers above, a per-second timeline and per-minute
percentiles) and removes the system. `scripts/run-all.sh` runs every system in turn, and
`scripts/market-matrix.sh` the rate sweeps ([MARKET_MATRIX.md](MARKET_MATRIX.md)). `run.sh` alone
defaults to the old layout; the published runs set
`BROKER_CPUS=0-5 BENCH_CPUS=6-13 PIN_THREE_NODES=1 NETEM_US=200` (the matrix's defaults).

Each result records what produced it: the host, every broker container's image digest
(`broker_images`) and command (`broker_commands`), the CPU sets, and the harness build
(`harness.binary_sha256_16` and its revision). A rerun builds the harness once and runs every
point with that binary (`MDBENCH_BIN`), so a comparison is never across harness changes by
accident. `scripts/update-readme.sh replay-1x|saturate|saturate-dedup` regenerates the README's
tables with `scripts/report.py`, and `scripts/charts.py` the sweep, fanout, deduplication and
failover charts (`docs/img/`).

## How the design was checked (and what changed)

The first implementation was critiqued for realism and for what could distort the
measurement. Each finding below changed the benchmark:

| Finding | Change |
|---|---|
| L2 messages were drawn in proportion to trades. In the data, BTC and ETH both send ~19 L2 messages a second although their trade counts differ by 1.7×: Binance batches depth diffs at a fixed cadence. | L2 is a fixed cadence per symbol; busier books put more levels in each message. |
| Tardis's `quotes` for Binance futures turned out to be top-of-book reconstructed at the L2 cadence (~20/s), not the real-time `@bookTicker` stream a trading system subscribes to. That understated quote traffic about 5×. | Quotes are calibrated on Binance's own bookTicker files: 2.3 updates per trade (BTC ~400/s on average). |
| Bursts were drawn per second, independently for each symbol. A feed spike hits every book at once, and bursts are sharper at 100 ms than at 1 s. | 100 ms burst intensity, with a market-wide factor every symbol shares; log-sd 0.44 and correlation 0.52, fitted to the raw trades by the method of moments. |
| Sequence numbers were assigned before events were sorted by time, which made in-order delivery look reordered. | Numbered in publish order; a unit test checks it. |
| The harness's own latency was too high (p99.9 10 ms, max 47 ms with no broker). Go's timers wake up to 1 ms late; a spinning pacer starved the network poller, which delayed every client's acks and reads by up to 10 ms (and showed up as a 10–40 ms median for every system); scheduled garbage collections made the pacer late. | Raw `nanosleep` on a dedicated high-priority thread; no spinning; garbage collection only near a memory limit; messages pre-generated. Floor now about 0.05 ms median, 0.5 ms p99. |
| The client was saturated at the spike's peak: one core could not generate, publish and consume ~60k msg/s. Every system's latency would then have measured the client. | 4 publishers instead of 8 (one venue rarely needs more feed handlers, and fewer connections batch better), per-second statistics summarised on the fly instead of kept as full histograms, messages pre-generated, and the client's CPU recorded and checked in every run. |
| A profile of the harness with no broker at 10x (460k msg/s) showed its own CPU in clock reads (`time.Now`, two clock reads each, 9%), a copy and allocation per replayed message, and subscriber zero's single lock; its p99 was 8.9 ms and p99.9 28 ms on two cores. | One monotonic clock read per timestamp, chunked cache replay with page-cache drops, symbol-sharded recorders for every subscriber, a generic stable sort in the generator (same order, so byte-identical cache files). Same messages, counts and checks; client CPU −24%, harness p99 2.5 ms and p99.9 6 ms on the same two cores. |
| With "send immediately" batching, clients and brokers spent their CPU on many tiny batches whatever the message rate (CPU barely changed between half and full rate). Feed handlers in production batch for a moment. | Every client that has a batching window uses 1 ms (Kafka 4's own Java client defaults to 5 ms). At the spike's peak this took Leader0's p99 from 171 ms to 10 ms and halved its broker CPU. |

## Limitations

- **One machine.** The three nodes of each cluster share one host and one disk, and talk
  over a Linux bridge (round trips of tens of microseconds). In production, nodes sit on
  separate hosts, often in separate racks or zones, with round trips of 0.1–1 ms, which add to
  every replicated write. `netem` adds 200 µs one way between broker containers (0.4 ms per round
  trip), the low end of that range; host-level effects (independent disks, NICs, failure domains)
  are not modelled. The comparison between systems is what this measures. Rates also drift with the
  host: Leader0's saturation was 7% lower on 2026-12-12 than on 12-11 with either image.
- **One real-time load run per system.** Each run is 18 minutes; a second run of the same system
  differs by a few percent at the median and more in the tails. Saturation numbers are the median of
  three runs. Leader0's live and durable points are the median of three runs (`REPEATS=3`), the
  other systems' one run.
- **Partitions and linger.** Kafka-style systems pay per produce request. With 6 partitions
  per topic, symbol keys and a 1 ms linger, Kafka's batches carry 3–10 records at the real-time load's
  rates (measured: `-opt batch_stats=true`, `scripts/kafka-analysis.sh`), and its brokers are
  CPU-bound at about 5,500 produce requests a second. With its Java client's default 5 ms linger
  its median halves and its p99 during the spike drops from about 33 ms to 20 ms; Leader0 at 5 ms keeps a
  similar tail, a higher median (3.3 ms) and less CPU. These are historical 1 MiB
  results from [the earlier analysis](../results/kafka-analysis/), not the December rerun.
- **Replica placement.** No system was tuned beyond the settings above. Each vendor's tuning
  guide could improve its numbers; the drivers accept options (`-opt key=value`) to try.
- **Crypto, one venue.** The profile is one exchange's top 50 symbols. A desk that takes many
  venues, or US equities' full depth, carries several times this load; `-scale` multiplies
  every rate.
