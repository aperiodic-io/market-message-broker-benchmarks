# Market-data pipelines on real trades

Four ways to turn a live trade feed into one-minute OHLCV + VWAP bars per symbol, run on the same
machine against the same day of real Binance trades:

| Stack | Ingest and storage | Compute | Output |
| --- | --- | --- | --- |
| **Precog + brrrrr** | [Precog](https://github.com/aperiodic-io/precog-client), one node, fsync before every ack, dedup by trade id | [brrrrr](https://github.com/aperiodic-io/brrrrr) streaming SQL (`--precog`) | JSON bars on Kafka |
| **Redpanda + brrrrr** | Redpanda 24.2, one node, `acks=all` | brrrrr | JSON bars on Kafka |
| **Redpanda + Timeplus Proton** | Redpanda 24.2 | Proton 3.0.33 materialized views | JSON bars on Kafka |
| **QuestDB** | QuestDB (latest image), ILP over TCP into a WAL table | a materialized view (`SAMPLE BY 1m`) | rows in a table |

brrrrr and Proton run the same SQL ([`sql/bars.sql`](sql/bars.sql); Proton 3 needs three small
dialect changes, [`sql/bars-proton.sql`](sql/bars-proton.sql)). QuestDB's view is in
[`bench.py`](bench.py) (`QDB_BARS`).

## Results

Every stack produced the same bars from the same trades: **27,024 bars holding 10,520,857 trades**
for the day (the last minute of each symbol stays open), with the same volume to the last digit
(QuestDB's last float digit differs).

### A day of trades, as fast as each stack takes them (`catchup`)

The pipeline runs while the producer sends the whole day; medians of 3 runs.

| | stored | last bar out | trades/s to last bar | server CPU | CPU per trade | peak memory |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| **Precog + brrrrr** | **7.2 s** | 14.1 s | 749k | 17.4 s | 1.65 µs | brrrrr 58 MB, Precog 521 MB, sink Redpanda 350 MB |
| Redpanda + brrrrr | 18.2 s¹ | 17.9 s¹ | 587k¹ | **14.9 s** | **1.41 µs** | brrrrr 43 MB, Redpanda 568 MB |
| Redpanda + Proton | 16.0 s¹ | 88.4 s | 119k | 46.8 s | 4.45 µs | Proton 197 MB, Redpanda 567 MB |
| QuestDB | 11.2 s | **11.3 s** | **934k** | 20.3 s | 1.93 µs | 394 MB |

¹ The Python Kafka producer's time: it sends about 600k trades/s.

- **QuestDB is the fastest bulk loader** on two cores; its view keeps up with its ingest. Tuned, it
  also uses less CPU than Precog + brrrrr ("Tuning QuestDB" below).
- **Precog + brrrrr** stores the day durably (fsync before every ack, dedup on) in 7.2 s, and has
  every bar out 3 s after QuestDB, on 14% less CPU.
- **Redpanda + brrrrr** uses the least CPU: Redpanda does no dedup and gets 1 MiB lz4 batches.
- **Proton** needs 2.7× Precog + brrrrr's CPU and 6.3× its time.

brrrrr reads Precog through the batched reader of aperiodic-io/brrrrr branch
`perf/precog-source-batches`. Main's reader queued every message on its own: the same day took
29.6 s to the last bar and 19.8 s of CPU (`results/2026-12-01.jsonl`, the first three Precog runs).
brrrrr runs with `--max-drift 1`, as production does; without it, about 2 s less CPU per run.

### Live, 20,000 trades/s (`live`)

Four minutes at 20,000 trades/s with wall-clock receive times; how long after its minute closes a
bar is out (57 bars: three full minutes of 19 symbols), and the servers' CPU over the run.

| | bar out after its minute closes, p50 / p99 | server cores in use | peak memory |
| --- | ---: | ---: | --- |
| **Precog + brrrrr** | 72 / 97 ms | 0.20 | brrrrr 20 MB, Precog 236 MB, sink Redpanda 344 MB |
| Redpanda + brrrrr | 74 / 80 ms | **0.16** | brrrrr 17 MB, Redpanda 473 MB |
| Redpanda + Proton | 131 / 133 ms | 0.22 | Proton 172 MB, Redpanda 473 MB |
| QuestDB | 398 / 438 ms² | 1.38³ | 427 MB |

- brrrrr and Proton close a window 50 ms after its end (`EMIT AFTER WINDOW CLOSE WITH DELAY 50ms`).
- ² QuestDB's view is updated as trades arrive; this is when a minute's first row appears in it
  (the previous minute is complete then), polled every 20 ms: 4 samples, one per minute.
- ³ Without the latency probe; with it, 1.69. QuestDB idles at 0.06 cores. Its WAL apply and view
  refresh on a steady trickle of commits are the cost, with the default configuration: tuned, it
  uses 0.18 cores ("Tuning QuestDB" below).

### Redundant collectors (`ab`)

Production runs two collectors per feed, each sending every trade. Here the first 1M trades go to a
fresh stack from collector A alone, then from A and B (B's copy 0-5 ms later), paced at 50,000/s
each so they stay in lockstep. The trades counted in the bars, A+B over A alone:

| | counted per trade | the bars |
| --- | ---: | --- |
| **Precog + brrrrr** | **1.000** | identical to A alone |
| Redpanda + brrrrr | 1.017 | 1.7% too much volume |
| Redpanda + Proton | 1.181 | 18% too much volume |
| QuestDB, `DEDUP UPSERT KEYS(timestamp, symbol, id)` | 2.000 | every trade twice |

Precog drops the second copy at ingest by its dedup id. Without that, each copy is counted or
dropped as late depending on when it arrives. QuestDB deduplicates only rows whose designated
timestamp is identical, and two collectors' receive times are not.

### The engine killed mid-run (`crash`)

2M trades; the engine is SIGKILLed after the first 1M and restarted.

| | bars written | distinct | trades in them |
| --- | ---: | ---: | ---: |
| **Precog + brrrrr** | 4,623 | 4,623 | 1,998,336 |
| Redpanda + brrrrr | 4,623 | 4,623 | 1,998,336 |
| Redpanda + Proton | 4,942 | 4,623 | 2,055,336 (319 bars written twice) |

An uninterrupted run gives 4,623 bars holding 1,998,336 trades. brrrrr's output is exactly once
across the kill (its checkpoints record the sinks' offsets, ADR-0007); Proton repeats the windows
since its last checkpoint (445 duplicates in an earlier run). QuestDB has no separate engine to kill.

### Tuning QuestDB (`questdb-variants.sh`)

The tables above run QuestDB with its defaults. Its live cost is not its materialized view: with
no view at all it uses the same 1.45 cores at 20,000 trades/s. Its worker pools spin (yield, then
nap) up to 10,000 times before they sleep, and a commit every few milliseconds never lets them.
Two changes fix most of it:

- **`REFRESH IMMEDIATE PERIOD (LENGTH 1m)`**: the view writes a minute once it has closed, as brrrrr
  emits a window, instead of rewriting the open minute on every commit.
- **Workers that sleep when idle, and fewer of them**: `QDB_*_WORKER_YIELD/NAP/SLEEP_THRESHOLD`
  of 1/2/3 for the shared, WAL-apply, view-refresh, ILP and HTTP pools; 2 shared, 1 WAL-apply and
  1 view-refresh worker (the `lowspin` list in the script).

Run on a later, slower host than the tables above, so Precog + brrrrr was run again beside it
(`results/2026-12-01-questdb-tuning.jsonl`, `results/2026-12-01-precog-brrrrr-rerun.jsonl`):

| | live: cores at 20k trades/s | live: bar out, p50 / p99 | a day at once: last bar | a day at once: CPU |
| --- | ---: | ---: | ---: | ---: |
| QuestDB, defaults (immediate view) | 1.47 | 291 / 349 ms | 16.1 s | 25.5 s |
| QuestDB, period view | 1.39 | 113 / 138 ms | 15.0 s | 27.3 s |
| QuestDB, `REFRESH EVERY 1m` (its shortest timer) | 1.44 | 15.9 s | | |
| QuestDB, no view | 1.45 | | 12.1 s | 21.1 s |
| QuestDB, immediate view + workers that sleep | 0.24 | 377 / 420 ms | 13.2 s | 17.7 s |
| **QuestDB, period view + workers that sleep** | **0.18** | **110 / 133 ms** | **11.5 s** | **15.6 s** |
| Precog + brrrrr | **0.17** | **110 / 111 ms** | 14.0-14.8 s | 17.5-18.2 s |

- **Tuned, QuestDB matches Precog + brrrrr live and beats it on a day at once.** Its live cores
  include the latency probe's queries (every 100 ms).
- What tuning does not change: QuestDB's dedup still needs equal timestamps (the redundant
  collectors' 2.000), its view is polled rather than pushed, and ILP over TCP has no acks.
- Not measured: how the sleeping workers affect QuestDB's query latency and bursts.

### What is not measured

- Replication: every stack is one node. Precog acks at 2 of 3 in production.
- Precog's own failover, and Redpanda's leader elections.
- More symbols or partitions, other workloads (order books, multi-interval pipelines).
- Tuned configurations: every product runs its defaults, apart from the settings above.
- `results/2026-12-01-discarded.jsonl` keeps the runs set aside, with the harness bugs they
  exposed fixed since: a live run whose producer flushed every millisecond, an A/B design whose
  collectors drifted apart, a crash run that stopped waiting before the restarted engine wrote.

## The data

[`data/convert.py`](data/convert.py) merges the 2026-11-27 daily `trades` files of
[data.binance.vision](https://data.binance.vision) for 19 USDT pairs (BTC, ETH, SOL, BNB, XRP,
DOGE, ADA, TRX, LINK, AVAX, SUI, LTC, DOT, PEPE, SHIB, NEAR, UNI, AAVE, WLD) into one stream in time
order: **10,522,045 trades**, a full day, written as the `TradeRecord` protobufs live-ingestion's
collectors send (Kafka, Precog) and as InfluxDB line protocol (QuestDB). The windows use the
receive time, the exchange time plus a seeded 2-30 ms.

```bash
for s in BTCUSDT ETHUSDT SOLUSDT ...; do
  curl -sO https://data.binance.vision/data/spot/daily/trades/$s/$s-trades-2026-11-27.zip && unzip $s-trades-2026-11-27.zip
done
python3 data/convert.py <csv-dir> <data-dir>
```

## Fairness

- **The same two cores for every stack.** The storage process (Precog, Redpanda) runs on core 2,
  the engine (brrrrr, Proton) on core 1; QuestDB, one process doing both, gets cores 1 and 2.
  The producer runs on core 3. In the Precog stack the sink Redpanda (bars only) shares core 2
  with Precog, and its CPU is counted.
- **CPU** is every server process's CPU seconds (cgroup `cpu.stat` for containers, `/proc` for
  processes) over the run. The producers' CPU is not counted.
- **Memory** is the peak anonymous memory (containers) or RSS (processes), sampled every 250 ms;
  the page cache of written files is not counted.
- **One node each**, so no stack pays for replication. Precog fsyncs before every ack (its
  default) and runs dedup as live-ingestion does (5-minute window); Redpanda acks after its
  fsync (`acks=all`); QuestDB's ILP over TCP has no acks at all.
- **Producers differ**, and this is a limit of the comparison: Precog's is Rust
  ([`producer/`](producer)), Kafka's is Python on librdkafka (`confluent-kafka`, lz4, 1 MiB batches),
  QuestDB's streams the ILP file over a socket. Where a stack's time is its producer's, the result
  says so.
- **Every stack's output is checked**: the number of bars, the trades and the volume they hold.

## Running it

```bash
cargo build --release -p brrrrr --features precog                 # in aperiodic-io/brrrrr
cargo build --release -p precog-cluster --bin precog-node         # in Precog
cargo build --release --manifest-path producer/Cargo.toml
pip install confluent-kafka
python3 bench.py <data-dir> catchup --reps 3
python3 bench.py <data-dir> live --rate 20000 --seconds 120
python3 bench.py <data-dir> ab
python3 bench.py <data-dir> crash --stacks precog+brrrrr,redpanda+brrrrr,redpanda+proton
```

`BRRRRR` and `PRECOG_NODE` point at the binaries; `ENGINE_CORE`, `BROKER_CORE` and `LOAD_CORE` move
the pinning. Docker runs Redpanda, Proton and QuestDB on the host network (ports 19092, 8123, 8463,
9000, 9009). Results are appended to `<data-dir>/results.jsonl`.

Host: 4 vCPU Intel Xeon @ 2.10 GHz, 15 GB RAM, Linux 6.18, Docker 29.9.
