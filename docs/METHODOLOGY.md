# Methodology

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
  of each system, below). Precog's Go client reports a batch's ack only when it next needs
  the slot, so its ack latency is not reported.
- **Delivery**: every subscriber tracks every (symbol, channel, sequence) in a bitmap, so
  missing, duplicated and out-of-order messages are counted exactly. A message is "out of
  order" if it arrives after a later message of the same symbol and channel.
- **Resources**: CPU, memory and disk writes of every broker container, from its cgroup, once
  a second, over the measured window.
- **The busiest minute**: p99 over the minute with the most scheduled messages (the crash).

Latencies are recorded in HdrHistograms (1 µs to 10 minutes, 3 significant digits) and
merged across subscribers.

## The workload

### Source data

The generator replays **Binance USD-M futures on 10 October 2025, 21:02–21:20 UTC**: the start
of the largest liquidation cascade in crypto history (about $19B liquidated that day). The
window opens quietly, and trade counts jump 3–4× within a minute at 21:12 and stay there.
The **50 most traded symbols** of the day are replayed (ETHUSDT, BTCUSDT, SOLUSDT ... EIGENUSDT).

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
partition, Valkey a stream key per partition; Precog has no partitions and uses one stream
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
| Precog | `target_copies: 3` (acks at 2), write caching `flush_delay_ms: 100` |
| Kafka | RF 3, `min.insync.replicas=2`, `acks=all`, no `log.flush.*` |
| Redpanda | RF 3 (Raft majority), `write_caching_default=true` |
| NATS JetStream | R3 file streams (Raft quorum), default `sync_interval` (2 min) |
| Pulsar | ensemble 3, write quorum 3, ack quorum 2, bookie `journalSyncData=false`; ledgers roll every 20k entries and bookie GC runs every minute so acknowledged data is reclaimed during the run (the first attempt filled the VM's disk), and the bookies' disk-full threshold is set by the space actually left |
| RabbitMQ Streams | 3 replicas, publish confirmed by a majority; streams never fsync per message |
| Iggy | 0.10.1-edge.2, the newest build (a pre-release; its Go SDK from the same tag). VSR cluster, replication factor 3, durability `replicated` (quorum commit, no storage barrier); retention 1.5 GB per topic in 64 MB segments (three copies of the whole replay do not fit the VM's disk); memory budgets sized for a 3 GB node: journals 1 GiB (the default is 8 GiB per node, which is what OOM-killed 0.10.0 here twice), memory pool 512 MiB, WAL budget 128 MiB per partition, served-transfer and repair caches 256 MiB (`systems/iggy/make-config.py`) |
| Valkey | primary + 2 replicas, `WAIT 1` after each pipelined batch (2 copies in memory), AOF `everysec` |
| QuestDB | **one node, one copy** (open-source QuestDB has no replication); WAL tables, commit mode `nosync`. It gets the 3 cores and 9 GB the others' three nodes share |
| Solace PubSub+ Standard (0.1× scenario) | HA group: primary and backup both spool guaranteed messages (acked once both have them), a monitor arbitrates; 3.5 + 3.5 + 2 GB. The free edition caps ingress at 10,000 msg/s, hence the 0.1× scenario. Its open-files start-up check is waived with Solace's `POST_IGNORE_NOFILE_ULIMIT_CHECK` (the VM caps open files at 20,000; ~20 connections are used) |

### Clients

Each driver uses the system's recommended Go client and its idiomatic asynchronous,
batching publish path, without compression (to keep CPU comparable). Every client batches
for **at most 1 ms** where it has such a setting (Kafka's `linger.ms`, Pulsar's
`BatchingMaxPublishDelay`, and the same in the Precog driver); the others send what has
queued while the previous request is in flight:

| System | Client | Publish | Subscribe |
|---|---|---|---|
| Precog | precog-client/go | per (publisher, stream) writer: what arrives within 1 ms goes out as one batch, up to 8 in flight | live feed (`Follow`) of the 3 streams |
| Kafka, Redpanda | franz-go 1.22 | async `Produce`, linger 1 ms, idempotent | direct assignment of all partitions |
| NATS | nats.go 1.56 `jetstream` | `PublishAsync`, up to 16k pending | ordered consumer per stream |
| Pulsar | pulsar-client-go 0.21 | `SendAsync`, batching with 1 ms max delay | exclusive subscription per subscriber, acks grouped |
| RabbitMQ | rabbitmq-stream-go-client 1.10 | `Send` (dynamic batching), confirms | consumer per stream from the first offset |
| Iggy | iggy/foreign/go 0.10 | per (publisher, partition) lane, everything queued as one `SendMessages` | long poll per partition |
| Valkey | valkey-go 1.0 | pipelined `XADD`s + `WAIT 1`, one batch in flight per publisher | `XREAD BLOCK` over all keys |
| Solace | solace.dev/go/messaging 1.10 (CGo; its own binary, run on Ubuntu 24.04 for glibc) | persistent publisher, publish receipts, back-pressure buffer of 4096 | a durable exclusive queue per subscriber, subscribed to `md/>`, auto-acknowledged. Runs with Go's default garbage collector: the API frees C memory in finalizers |
| QuestDB | go-questdb-client 4.3 (ILP over HTTP), pgx 5 | what arrives within 1 ms as one HTTP request per publisher, acked once committed to the WAL | per table, SQL queries for the rows past each publisher's last sequence number (no subscriptions in QuestDB) |

`internal/drivers/*.go` has each in full; every choice above is commented there.

## The saturation scenario

The replay asks what a system feels like at the market's own rate. The saturation scenario asks
how much it can take: the same messages (the replay's 38.2 million, looped with fresh sequence
numbers so every message stays unique), the same topics and two subscribers, but sent **as fast
as the system takes them**.

- **Repeated, long runs.** Each system runs **3 times**, each 1 minute of warm-up and **5
  measured minutes** (the harness floor once). Solace PubSub+ is left out: its free edition's
  10k msg/s licence cap would be its result. The
  tables show the median run and the range across runs, and two steadiness figures from the
  per-second acknowledgements: the **sustained floor**, the 5th percentile of 10-second
  windows (a system that stalls for a few seconds shows a low one), and the coefficient of
  variation per second.
- **Back-pressure sets the pace.** **8 publishers** send whenever there is room for more, with up
  to **200,000 messages unacknowledged**. A system's throughput is the rate at which it
  acknowledges (durably, in the same durability class as the replay) and delivers. Kafka's
  throughput was the same with 100,000 and 200,000 outstanding; Precog's rose with the window
  (latency-bound), and 200,000 is where its gains flattened.
- **The client must not be the limit.** The client gets **2 cores** and the system **2** (CPUs
  0–1, shared by all of its containers). On its own the client delivers 1.3 million msg/s, and
  at saturation it records latency for one message in eight (chosen by sequence number) while
  counting every message and checking every message for loss, duplication and order. Each result
  records the client's CPU; a saturated client is flagged.
- **Precog is tuned at both layers for this scenario**, as its README advises for peak
  throughput: a build of the latest main (12f8a48) with the multi-threaded runtime, and its Go
  client from the same commit with a non-blocking acknowledgement API (`Reap`, `Oldest`,
  `Reaped`; vendored in `third_party/precog-client-go`, proposed upstream in
  aperiodic-io/precog#501), so that the driver learns of each ack without blocking on `Sync`.
  The replay used the pinned release image and its single-threaded runtime. Controls: the same
  main build with the single-threaded runtime (row "Precog (single-threaded runtime)", 3 runs);
  the main build with the earlier protocol, 4 publishers, 100,000 outstanding and 3 minutes
  (`results/saturate-probe/`, 308k msg/s); and the release image with the earlier client and
  protocol, re-run the same day (393k msg/s; 594k the day before). The release image cannot
  run with the new client: they speak different peer protocols.
- **Retention is capped** so that minutes at full speed fit the disk: Kafka and Redpanda 128 MB
  per partition (32 MB segments; Kafka checks retention every 10 s and deletes removed segments
  after 1 s), NATS 128 MB per stream, RabbitMQ 128 MB per stream, Precog its usual 4 GB per node,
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
**Precog** (dedup ids, `dedup_window_ms` 2 minutes). Kafka's idempotent producer and Redpanda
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

One 4-vCPU, 15 GB VM (Linux 6.18, Docker 29, overlayfs on a virtual disk). Every container of
the system under test is pinned to CPUs 0–2 and shares them, whatever the number of
containers (Pulsar runs seven JVMs in the same three cores that Precog runs three
processes in): every system gets the same budget. The benchmark client (generator,
publishers, subscribers) runs in its own container on CPU 3. Each node is capped at 3 GB
of memory (Pulsar's seven containers share about 10.5 GB).

The client's own floor is measured as a system of its own: `-system null` delivers in process,
with no broker, through the same generator, pacer and recorders (the first row of the results).

The client is never allowed to be the bottleneck, or every system would look slow: each
result records the client container's CPU, average and busiest 10 seconds, and the report flags
a run whose client was saturated.

How the client keeps its own cost and jitter down:

- The messages of a scenario are generated once, before the clock starts, into a file every
  run of that scenario replays (byte-identical input for every system; reading it back costs
  a fraction of generating it).
- One pacer thread hands every message to its publisher at its scheduled time. It sleeps with
  a raw `nanosleep` (Go's timers wake up to 1 ms late) on its own OS thread at nice -20, does not
  sleep for gaps under 50 µs, and stamps a message sent early with its actual send time, so
  sending early never flatters a system.
- The garbage collector runs only near a memory limit (scheduled collections made the pacer late).

## Running it

`scripts/run.sh <system>` starts the system, runs the benchmark in a container next to it,
writes `results/<label>.json` (all the numbers above, a per-second timeline and per-minute
percentiles) and removes the system. `scripts/run-all.sh` runs every system in turn.
`scripts/report.py` makes the tables and charts.

## How the design was checked (and what changed)

The first implementation was critiqued for realism and for what could distort the
measurement. Each finding below changed the benchmark:

| Finding | Change |
|---|---|
| L2 messages were drawn in proportion to trades. In the data, BTC and ETH both send ~19 L2 messages a second although their trade counts differ by 1.7×: Binance batches depth diffs at a fixed cadence. | L2 is a fixed cadence per symbol; busier books put more levels in each message. |
| Tardis's `quotes` for Binance futures turned out to be top-of-book reconstructed at the L2 cadence (~20/s), not the real-time `@bookTicker` stream a trading system subscribes to. That understated quote traffic about 5×. | Quotes are calibrated on Binance's own bookTicker files: 2.3 updates per trade (BTC ~400/s on average). |
| Bursts were drawn per second, independently for each symbol. A liquidation cascade hits every book at once, and bursts are sharper at 100 ms than at 1 s. | 100 ms burst intensity, with a market-wide factor every symbol shares; log-sd 0.44 and correlation 0.52, fitted to the raw trades by the method of moments. |
| Sequence numbers were assigned before events were sorted by time, which made in-order delivery look reordered. | Numbered in publish order; a unit test checks it. |
| The harness's own latency was too high (p99.9 10 ms, max 47 ms with no broker). Go's timers wake up to 1 ms late; a spinning pacer starved the network poller, which delayed every client's acks and reads by up to 10 ms (and showed up as a 10–40 ms median for every system); scheduled garbage collections made the pacer late. | Raw `nanosleep` on a dedicated high-priority thread; no spinning; garbage collection only near a memory limit; messages pre-generated. Floor now about 0.05 ms median, 0.5 ms p99. |
| The client was saturated at the crash peak: one core could not generate, publish and consume ~60k msg/s. Every system's latency would then have measured the client. | 4 publishers instead of 8 (one venue rarely needs more feed handlers, and fewer connections batch better), per-second statistics summarised on the fly instead of kept as full histograms, messages pre-generated, and the client's CPU recorded and checked in every run. |
| With "send immediately" batching, clients and brokers spent their CPU on many tiny batches whatever the message rate (CPU barely changed between half and full rate). Feed handlers in production batch for a moment. | Every client that has a batching window uses 1 ms (Kafka 4's own Java client defaults to 5 ms). At the crash peak this took Precog's p99 from 171 ms to 10 ms and halved its broker CPU. |

## Limitations

- **One machine.** The three nodes of each cluster share one host and one disk, and talk
  over a Linux bridge (round trips of tens of microseconds). In production, nodes sit on
  separate hosts, often in separate racks or zones, with round trips of 0.1–1 ms, which add to
  every replicated write. The kernel of the test VM has no `netem`, so this was not emulated.
  Absolute latencies are therefore lower than a real deployment's; the comparison between
  systems is what this measures.
- **One run per system.** Each run is 18 minutes; numbers from a second run of the same system
  differ by a few percent at the median and more in the tails.
- **Partitions.** Kafka-style systems pay per partition batch. With 6 partitions per topic
  and symbol keys, a 1 ms window holds about one message per partition at these rates, so
  their CPU goes to per-batch overhead. Fewer partitions, or a longer linger, would cut it
  at the cost of parallelism or latency.
- **Replica placement.** No system was tuned beyond the settings above. Each vendor's tuning
  guide could improve its numbers; the drivers accept options (`-opt key=value`) to try.
- **Crypto, one venue.** The profile is one exchange's top 50 symbols. A desk that takes many
  venues, or US equities' full depth, carries several times this load; `-scale` multiplies
  every rate.
