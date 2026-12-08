# Unbatched profile: no linger, one record per send

`scripts/market-matrix.sh unbatched` with `linger=0 batch_records=1` and
`-opt batch_stats=true`: every message is handed to the SDK as its own batch as
soon as the pacer produces it. Kafka and Redpanda use the vendored franz-go fork
(`kgo.ProducerBatchMaxRecords`); every client log in
`results/raw/unbatched/*/*.mdbench.log` reports `max 1 records per batch`.
NATS publishes and acknowledges each message and ignores the batching options;
Pulsar disables batching at zero linger. Same settings as the live sweep:
1-minute warm-up, 1-minute window at offset 9, two subscribers, 10 ms p99 SLA,
3.2-core client budget, pinned three-node brokers with 200 µs inter-broker delay.

The sweep stops raising the rate once p99 exceeds 1 s or a run does not finish,
so missing higher-rate points are skipped, not lost. Recorded 2026-12-07/08.

| System | binary/unified | json/split |
|---|---|---|
| NATS Core (non-durable) | PASS x1 1.4 ms, x2 2.1 ms; x5 FAIL 37 ms; x10 client CPU | PASS x1 1.5 ms, x2 2.7 ms; x5/x10 client CPU |
| RabbitMQ | x1 333 ms, x2 536 ms, x5 17.6 s (all over client CPU) | x1 4.7 s (client CPU) |
| NATS JetStream | x1 16.8 s | x1 232 ms, x2 65 s |
| Pulsar | x1 52 s (client CPU) | x1 85 s, 326,861 failed (client CPU) |
| Fibre | x1 118 s, x2 347 s | x1 103 s |
| Redpanda | x1 188 s | x1 162 s |
| Kafka (acks=all) | x1 341 s (client CPU) | x1 269 s (client CPU) |
| Kafka (leader) | x1 188 s (client CPU) | x1 155 s (client CPU) |
| QuestDB | unsupported | x1 272 s |
| Iggy | x1 ≥600 s (histogram cap) | x1 592 s |
| Valkey | x1 did not finish in 45 min | x1 did not finish in 45 min |

Every completed point had zero missing, duplicate, reordered and malformed
deliveries. Notes for interpretation:

- Only Core NATS meets the SLA unbatched, and it has no persistence or
  replication. Every durable system saturates at 1x (NATS JetStream JSON at 2x)
  once each record costs its own replicated round trip.
- franz-go allows one in-flight produce request per broker with idempotence, so
  Kafka/Redpanda unbatched are strictly sequential per broker. Fibre pipelines
  up to eight single-record batches; Iggy, Valkey and QuestDB send synchronously.
- Kafka's client CPU comes from Go GC thrash: the driver lets franz-go buffer up
  to 2^20 records, and with one batch object per record the heap reaches the
  harness's 2.5 GiB soft limit (GC is otherwise disabled). Kafka/Redpanda/Pulsar
  `failed` counts are records still buffered (or, for Pulsar, refused by its
  nonblocking queue) when the 120 s drain ended; Fibre, Iggy and Valkey instead
  keep draining past the deadline. Backlog semantics therefore differ by driver.
- NATS JetStream varies strongly between otherwise equivalent runs: the earlier
  `live/binary-unified/nats-x1` (same effective settings) recorded p99 561 ms.
