# Producer batching audit

**Historical audit:** the December 5 results below used the previous 1 ms / 64 KiB
policy and NATS stop-and-wait publisher. Current code defaults to zero linger and
a 1 MiB target, and NATS publishes asynchronously without a per-batch flush. The
figures in this audit do not measure those revised paths.

Kafka's high saturation throughput is consistent with amortizing each replicated
produce request over many records. Linger is a maximum aggregation window, not a
fixed sleep between requests, nor a guarantee that every broker emits equal-sized
batches. Under backlog, batches fill before linger expires; available in-flight
requests, partition layout, acknowledgments and CPU also affect throughput.

Kafka and Redpanda already used the **same driver and settings**: franz-go,
`ProducerLinger(1ms)`, `ProducerBatchMaxBytes(1048576)`, no compression,
idempotence enabled, `acks=all`. There was no Kafka-only 5 ms linger setting.
The optional `linger` override worked for Kafka, Redpanda, Leader0 and QuestDB,
but Pulsar hardcoded 1 ms and the other drivers ignored it.

## What differed

| Producer | Before December 5 correction | December 5 implementation |
|---|---|---|
| Kafka / Redpanda | 1 ms, 1 MiB encoded record batches | shared linger and byte target, native SDK |
| Pulsar | hardcoded 1 ms, 1 MiB, 10,000 messages | shared linger and byte target, 4,096-message safety ceiling |
| Leader0 | 1 ms, SDK ceiling of 1 MiB / 4,096 events | common collector, counts event encoding bytes |
| Iggy | drain queue immediately, at most 4,096 messages, no byte target | common collector then `SendMessages` |
| Valkey | drain queue immediately, at most 4,096 commands, no byte target | common collector then pipelined `XADD` + `WAIT` |
| RabbitMQ Streams | dynamic SDK batching, at most 1,000 messages; no linger | common collector then explicit `BatchSend` |
| QuestDB | 1 ms, at most 10,000 rows, no byte target | common collector then HTTP flush |
| NATS JetStream | individual `PublishAsync` calls | common collector, then individual `PublishAsync` calls and connection flush |

The December 5 shared defaults were **1 ms linger and 64 KiB per batch**. At 64 KiB, the
24-byte benchmark header alone ensures fewer than 4,096 records fit, making
the SDK record-count ceiling irrelevant to the default comparison. Override with
`-opt linger=5ms -opt batch_bytes=1048576`, or set `BATCH_LINGER` and `BATCH_BYTES`
when using the shell runners. The common option now accepts 1 KiB through 32 MiB;
Leader0 separately rejects targets above its SDK's 1 MiB limit. Other clients and
brokers can impose their own limits. Invalid settings fail before broker setup.
`batch_records` defaults to 4,096 for the adapter collectors and Pulsar and can
be raised per run; Leader0 enforces its own 4,096-record ceiling. Since policy
version 3, Kafka and Redpanda also apply it through `kgo.ProducerBatchMaxRecords`,
added in the vendored franz-go fork under `third_party/franz-go`.
`linger=0 batch_records=1` (`scripts/market-matrix.sh unbatched`) sends every
record in its own batch for the adapter collectors, Leader0, Kafka and Redpanda;
`-opt batch_stats=true` logs records per batch to confirm it. NATS ignores the
batching options. `linger=0` alone drains only queued records in adapter collectors; Pulsar disables
batching because its SDK interprets a zero delay as its default delay.

The target is not identical on-wire bytes: Kafka and Pulsar count SDK-encoded
records, Leader0 counts event bytes, and the remaining collectors count payload
bytes. Framing, keys and metadata differ. A single record over an adapter target
is sent alone and remains subject to the broker's own message limit. Adapter
collectors, Pulsar and (from policy version 3) franz-go have a 4,096-record
safety ceiling matching Leader0's SDK. Upstream franz-go has no record-count
setting; the vendored fork adds one. Very small records can hit
that ceiling before the byte target. These remaining API differences must be
considered when interpreting results.

RabbitMQ's frame allowance is 4 MiB on the client and all three servers, so a
1 MiB payload batch plus framing fits. This is separate from the shared batch
target. The [RabbitMQ stream configuration](https://www.rabbitmq.com/docs/stream#maximum-frame-size)
documents the negotiated frame limit.

Batch scope and pipelining retain each API's topology: Kafka, Redpanda, Pulsar,
Iggy and RabbitMQ batch per partition and publisher; Leader0 per stream and
publisher; Valkey and QuestDB per publisher. Native in-flight limits also differ.
Equal controls cannot make these protocols identical, and this benchmark does
not describe the settings as equal requests or equal batch sizes.

## Reproduce

December 5 JSON results record both effective options and
`batching_policy_version: 1`; revised results use version 2. The suite reruns old results and results with
different batching settings instead of silently resuming them.

```bash
# Apply exactly these controls to every system in a fresh suite.
BATCH_LINGER=1ms BATCH_BYTES=65536 scripts/run-all.sh saturate

# Controlled saturation sweeps, with Kafka-protocol batch instrumentation.
scripts/batching-audit.sh kafka redpanda

# Smaller matrix or other adapters.
LINGERS='1ms' BATCH_SIZES='65536 1048576' scripts/batching-audit.sh leader0 iggy
```

The audit writes separate results under `results/batching-audit/`; it does not
replace the published tables. The earlier Kafka analysis remains historical evidence from before this correction.
The full December 5 rerun and its limitations are documented in the README. Short local runs verify behavior and investigate
sensitivity; their rates should not be substituted into the original ranking.

## Validation

`go test -race ./...` covers policy validation, native Kafka/Redpanda and Pulsar
settings at zero, 1 ms and 5 ms, adapter byte boundaries, order, queue closure,
and the record-count ceiling. `go vet ./...` and shell syntax checks also pass.

The opt-in `TestBrokerBatchingIntegration` sends 2,500 records of 8 KiB through
three topics and two partitions, checking every acknowledgment callback and
delivery. It passed against disposable three-node Leader0, RabbitMQ and Valkey
clusters with defaults, 5 ms / 1 MiB, and zero linger / 64 KiB. Compile it with
`CGO_ENABLED=0 go test -c -o bin/drivers.test ./internal/drivers` and run the
binary inside the broker network with `BROKER_TEST_SYSTEM` and
`BROKER_TEST_BROKERS` set. Setup replaces its `batching.*` test topics (and
Iggy's `md` stream), so use a disposable cluster. It skips during ordinary tests.

Local saturation results and traces: [2026-12-04 sensitivity check](../results/batching-audit/README.md).
