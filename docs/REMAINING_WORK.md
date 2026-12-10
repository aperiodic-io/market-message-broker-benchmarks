# Remaining benchmark work

Status as of December 10, 2026. PR #4 reran every system under batching policy
version 3. Leader0 (formerly Fibre) was then rerun on main at 3d5c518f, with the
image and the Go client from that commit, and three runs per live and durable
point: [results/LEADER0-3d5c518f.md](../results/LEADER0-3d5c518f.md). No benchmark
is running.

## Leader0 at 3d5c518f

- The 3d5c518f client keeps up to 128 batches in flight per producer (the Dec 2
  client: 8). With linger 1 ms or 5 ms every point is the same or better. With
  zero linger, bursts go out as tiny batches that saturate each node's single
  runtime thread: live, replay, fanout and failover latency is 2–20× worse, and
  split-topic saturation subscribers fell to 6k–21k msg/s. Capped at 8 (`-opt max_in_flight=8`,
  diagnostic only), the same client does better than the Dec 2 one everywhere
  measured (saturation 1.00M msg/s, nothing missing). This goes back to Leader0.
- Unbatched now keeps up at x1 (p99 1.9 s, was 127 s); the node thread is next.
- saturate-dedup now checks order per publisher (0 reordered in every run) and
  reports order across publishers, which Leader0 does not promise, separately.
- The same-client A/B of aaf195e and 3d5c518f (`results/diagnostics/image-ab/`)
  found no image regression at the low-rate points.

## What changed in policy version 3

- `third_party/franz-go` is franz-go v1.22.3 with one addition,
  `kgo.ProducerBatchMaxRecords`. Kafka and Redpanda now honour `batch_records`
  like the adapter collectors, Pulsar and Leader0 (default ceiling 4,096).
  Before this, `batch_records=1` still produced up to 407 (Kafka) and 7,102
  (Redpanda) records per batch. Kafka/Redpanda live, durable and replay results
  are within run-to-run noise of their v2 values.
- `scripts/market-matrix.sh unbatched` runs `linger=0 batch_records=1` with
  `-opt batch_stats=true`; client logs confirm one record per batch. It stops
  raising the rate at the first saturated point (p99 > 1 s) or failed run.
- `scripts/run.sh` keeps each client log as `results/raw/<label>.mdbench.log`.
  A failed point no longer aborts a matrix sweep.

## What is complete

- Unbatched sweeps, both variants (`results/unbatched/README.md`). Only Core
  NATS (non-durable) meets the 10 ms p99 SLA unbatched; every durable system
  saturates at 1x (JetStream JSON/split at 2x).
- All ten 3 + 15 minute replays (`results/replay-1x/`). Leader0, Kafka, Redpanda,
  Iggy, QuestDB and Valkey delivered everything. RabbitMQ delivered everything
  but fell 228 s behind and exceeded the client CPU budget. Pulsar filled its
  client memory buffer and failed 9.86M sends. JetStream with 128 MiB per
  stream lost 4.08M messages for a lagging subscriber; with 512 MiB
  (`replay-1x/nats-max-bytes-512mib.json`) it lost none but p99 was 184 s.
- All 28 saturation points (`results/saturate/`). Kafka (~1.0M/s) and Redpanda
  (~930k/s) delivered everything; Leader0 is above. RabbitMQ, Iggy and QuestDB
  acknowledged faster than subscribers read; Iggy r3 logged missing segment
  files and `unauthenticated` client errors; Valkey hit `maxmemory`; JetStream
  and Pulsar fell far behind.
- Kafka, Kafka leader and Redpanda live and durable sweeps under v3. Redpanda
  binary/unified durable is under 10 ms p99 at x1 and x2; 5 ms linger lowers
  Kafka's p99 and roughly halves its broker CPU versus 1 ms.
- JetStream variance control: four equivalent live binary/unified x1 runs gave
  p99 162 ms, 561 ms, 1,118 ms and 16.8 s. Single JetStream points cannot be
  ranked.

## Known harness limitations (from review)

1. At `linger=0` Pulsar disables batching while other drivers drain queued
   records, so the live profile does not apply equal policy to Pulsar.
2. NATS JetStream and Core ignore every batching option.
3. The slow-subscriber delay is applied per handler goroutine, and drivers use
   1 to 18 goroutines, so slow-subscriber results are not comparable.
4. `run-all.sh` resumes results that match batching options but not CPU sets,
   in-flight limits, minutes or network delay. Use `FORCE=1` after changes.
5. Backlog semantics differ at drain end: Kafka/Redpanda fail buffered records,
   Pulsar refuses sends when its queue is full, and Leader0, Iggy and Valkey keep
   draining past the deadline. `failed` and `missing` are not comparable across
   drivers under overload; "missing" means not delivered before the run ended.
6. GC is disabled with a 2.5 GiB soft limit. A driver that buffers millions of
   records (Kafka unbatched) thrashes the GC and exceeds the client CPU budget.
7. Subscriber zero holds a global recorder mutex for timeline statistics, which
   can make it lag first; Iggy, Valkey and QuestDB send one batch per lane.
8. `PIN_THREE_NODES` uses fixed CPU sets 0-1, 2-3, 4-5 regardless of
   `BROKER_CPUS`.

## Still open

- Fix or document limitations 1 to 5 before publishing rankings.
- Size JetStream retention for the replay (512 MiB per stream avoided loss)
  and Valkey `maxmemory` for saturation; record the settings in results.
- Verify node roles in failure injection and measure leadership changes.
- Decide which Leader0 client setting the headline tables use: the client's
  default window (128, as published) or a smaller one; rerun once Leader0 changes
  the default or the client coalesces.
- Rerun the other systems' live and durable points three times each (only
  Leader0's have repeats).
- Move from the vendored Leader0 client to leader0-core once the mirror carries
  3d5c518f or a release.
