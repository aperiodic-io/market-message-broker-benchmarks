# Local batching sensitivity check, 2026-12-04

One run per cell on an AMD EPYC-Rome VM (16 vCPUs, 32 GiB), with broker containers
sharing CPUs 8-9 and the client on 10-11. Kafka 4.2.0 and Redpanda 25.3.1; three
nodes, RF 3, acks=all / min ISR 2, 6 partitions per topic, 8 publishers, 2 complete
subscribers, 200,000 messages in flight, 60 s warm-up + 60 s measured. Every run
uses linger 1 ms and the same generated input cache (default profile, scale 1,
seed 1), with payload compression disabled. Retention is 32 MiB per partition
and segments 8 MiB for both brokers, to fit the local disk.

| Broker | Byte target | Acknowledged msg/s | Produce requests/s (sampled) | Records/batch (sampled) | Broker cores |
|---|---:|---:|---:|---:|---:|
| kafka | 64 KiB | 194,200 | 992 | 63.6 | 1.97 |
| kafka | 1024 KiB | 496,841 | 365 | 452.9 | 1.95 |
| redpanda | 64 KiB | 399,380 | 2,135 | 76.7 | 1.86 |
| redpanda | 1024 KiB | 659,204 | 683 | 352.8 | 1.83 |

All four runs had zero publish failures and zero missing, duplicate, reordered
or malformed messages at both subscribers. JSON files retain the full timeline
and resource summary; resource samples are in `../raw/batching-audit/` and
`batch-stats.txt` contains the client batch traces. Sampled request rates and
batch sizes use the ten-second log samples ending within the measured window.
The client used 1.06-1.82 cores on average, with busiest ten-second windows
1.30-1.87 of the allocated two cores.

Kafka's 1 MiB target yielded 2.56 times the acknowledged rate of its 64 KiB target
in these runs, at the same linger. Both brokers benefited from larger batches.
This supports batching as an important explanation for high saturation rates;
it does not establish a universal ranking or isolate all causes of Kafka's
published advantage. Kafka and Redpanda already had identical settings before
the correction. The other drivers did not.

These are short sensitivity checks on a shared VM, not replacements for the
published three-run, five-minute results. Workload records are identical and
ordered, but the portion traversed in a wall-clock measurement can differ with
speed. Background VM activity and the smaller retention cap also limit direct
comparison with the published numbers. An earlier attempt exhausted disk with
the original retention cap and was excluded; all four retained results completed
with the smaller common cap.

Reproduce each result with the corresponding system and byte target:

```bash
LABEL=batching-audit/kafka-1ms-65536 BROKER_CPUS=8-9 BENCH_CPUS=10-11 \
  scripts/run.sh kafka -saturate -warmup 1 -minutes 1 -drain 30s \
  -shards 8 -in-flight 200000 -opt linger=1ms -opt batch_bytes=65536 \
  -opt batch_stats=true -opt retention.bytes=33554432 \
  -opt topic.config=segment.bytes:8388608
```

Live functional checks also passed on three-node Leader0 (then named Fibre), RabbitMQ and Valkey
clusters with defaults (1 ms / 64 KiB), 5 ms / 1 MiB and zero linger / 64 KiB.
Each case sent 2,500 records of 8 KiB and checked all acknowledgment callbacks
and deliveries. Those ran on separate Docker networks and CPUs 12-15; see
`integration-validation.txt`. Native SDK option tests cover Kafka/Redpanda and
Pulsar; Iggy and QuestDB use the same tested collector, but their live broker
paths were not rerun in this audit.
