# Remaining benchmark work

Status as of December 11, 2026 (evening). PR #4 reran every system under batching
policy version 3. Leader0 (formerly Fibre) was then rerun on main at ba97e82, with that
image, the published Go client db7b523 and `--threads 2` per node, on the optimized harness,
with three runs per live and durable point:
[results/LEADER0-ba97e82.md](../results/LEADER0-ba97e82.md) (earlier:
[691158c](../results/LEADER0-691158c.md), [3d5c518f](../results/LEADER0-3d5c518f.md)).
No benchmark is running.

## Leader0 at ba97e82

- Open, with Leader0 (aperiodic-io/darkfiber#841 and the failover report):
  - After a node is killed, publishing with the db7b523 client falls to about 17k msg/s
    for the rest of the run (ack p99 241 s, nothing lost); the 691158c image with the
    same client does the same, the 4d76075 client did not.
  - A slow push (`Follow`) subscriber holds back every live subscriber (p99 5.3 s with
    one slow beside 10 live; with one stream, the live ones fall to its pace).
  - A `Follow` ends when one of its nodes goes and has no position; failover with
    `Follow` subscribers leaves them stopped. `-opt read=tail` resumes without loss.
  - json-split x10 is 29 ms.
- The failover headline is now `read=tail`; the `Follow` run is kept as
  `results/failover/leader0-follow-leader0-0.json`.
- saturate-dedup checks order per publisher (0 reordered in every run) and reports order
  across publishers, which Leader0 does not promise (about 6% with two threads), separately.

## What changed in policy version 3

- `third_party/franz-go` is franz-go v1.22.3 with one addition,
  `kgo.ProducerBatchMaxRecords`. Kafka and Redpanda now honour `batch_records`
  like the adapter collectors, Pulsar and Leader0 (default ceiling 4,096).
  Before this, `batch_records=1` still produced up to 407 (Kafka) and 7,102
  (Redpanda) records per batch. Kafka/Redpanda live, durable and replay results
  are within run-to-run noise of their v2 values.
- `scripts/run.sh` keeps each client log as `results/raw/<label>.mdbench.log`.
  A failed point no longer aborts a matrix sweep.

## What is complete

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
   records thrashes the GC and exceeds the client CPU budget.
7. Iggy, Valkey and QuestDB send one batch per lane. (Subscriber zero's global
   recorder mutex is gone: every subscriber's recorder is sharded by symbol.)
8. `PIN_THREE_NODES` uses fixed CPU sets 0-1, 2-3, 4-5 regardless of
   `BROKER_CPUS`.

## Still open

- Fix or document limitations 1 to 5 before publishing rankings.
- Size JetStream retention for the replay (512 MiB per stream avoided loss)
  and Valkey `maxmemory` for saturation; record the settings in results.
- Verify node roles in failure injection and measure leadership changes.
- Rerun the other systems' live and durable points three times each (only
  Leader0's have repeats).
- Rerun the other systems on the optimized harness (results record the build in
  `harness`); the paired check found it changes Core NATS a lot, Kafka and Leader0 not.
