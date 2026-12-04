## Latency

| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, cascade minutes | publish ack p99 | delivered |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| harness floor (no broker) | 0.04 | 0.24 | 2.00 | 67.3 | 0.17 | 0.19 | 0.08 | all, in order |
| Fibre | 1.40 | 15.4 | 66.2 | 185 | 4.64 | 18.1 | 20.4 | all, in order |
| Apache Iggy | 6.37 | 34.3 | 77.4 | 256 | 19.7 | 35.4 | 29.6 | all, in order |
| Redpanda | 5.45 | 37.4 | 125 | 391 | 14.8 | 40.3 | 38.9 | all, in order |
| Apache Kafka | 13.1 | 38.9 | 112 | 347 | 34.4 | 40.0 | 37.5 | all, in order |
| QuestDB (1 node, 1 copy) | 38.0 | 585 | 1.3 s | 2.2 s | 128 | 524 | 149 | all, in order |
| Apache Pulsar | 34.1 | 618 | 965 | 1.6 s | 115 | 669 | 525 | all, in order |
| NATS JetStream | 13.3 | 788 | 4.2 s | 7.8 s | 22.2 | 745 | 1.3 s | all, in order |
| Valkey Streams | 0.79 | 1.7 s | 2.4 s | 2.8 s | 95.4 | 1.5 s | 1.8 s | all, in order |
| RabbitMQ Streams | 1.7 s | 135.8 s | 152.0 s | 155.5 s | 168 | 103.9 s | 1.5 s | all, in order |

## CPU, memory and throughput

| System | delivered msg/s, average | delivered msg/s, busiest second | MB/s | broker CPU (cores of 3) | broker CPU per message (µs) | broker memory, peak | client CPU, busiest 10 s (of 1) |
|---|---:|---:|---:|---:|---:|---:|---:|
| harness floor (no broker) | 38k | 84k | 7.2 | – | – | – | 0.40 |
| Fibre | 38k | 84k | 7.2 | 0.99 | 26 | 3.6 GiB | 0.89 |
| Apache Pulsar | 38k | 103k | 7.2 | 2.37 | 62 | 15.7 GiB | 0.99 ⚠ saturated |
| Valkey Streams | 38k | 109k | 7.2 | 2.41 | 63 | 18.5 GiB | 0.82 |
| Redpanda | 38k | 85k | 7.2 | 2.47 | 65 | 8.0 GiB | 0.91 |
| QuestDB (1 node, 1 copy) | 38k | 130k | 7.2 | 2.70 | 71 | 7.9 GiB | 0.71 |
| Apache Kafka | 38k | 84k | 7.2 | 2.73 | 72 | 10.0 GiB | 0.96 |
| Apache Iggy | 38k | 84k | 7.2 | 2.73 | 72 | 7.8 GiB | 0.93 |
| NATS JetStream | 38k | 112k | 7.2 | 2.74 | 72 | 5.1 GiB | 0.92 |
| RabbitMQ Streams | 34k | 149k | 7.2 | 2.91 | 76 | 10.4 GiB | 0.99 ⚠ saturated |
