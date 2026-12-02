## Latency

| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, cascade minutes | publish ack p99 | delivered |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| harness floor (no broker) | 0.04 | 0.24 | 2.54 | 42.6 | 0.19 | 0.22 | 0.11 | all, in order |
| Precog | 1.55 | 26.5 | 176 | 594 | 3.97 | 37.2 | n/a | all, in order |
| Apache Kafka | 12.9 | 54.5 | 149 | 500 | 40.9 | 59.4 | 53.0 | all, in order |
| Apache Iggy | 8.62 | 82.0 | 172 | 699 | 65.7 | 87.6 | 67.1 | all, in order |
| Redpanda | 2.91 | 110 | 308 | 599 | 8.06 | 125 | 110 | all, in order |
| Apache Pulsar | 22.0 | 234 | 440 | 761 | 119 | 268 | 186 | all, in order |
| NATS JetStream | 11.0 | 279 | 710 | 1.9 s | 23.1 | 326 | 506 | all, in order |
| QuestDB (1 node, 1 copy) | 40.0 | 294 | 766 | 1.2 s | 132 | 396 | 69.6 | all, in order |
| Valkey Streams | 0.87 | 371 | 1.4 s | 1.8 s | 13.9 | 201 | 439 | all, in order |
| RabbitMQ Streams | 169 | 4.6 s | 6.1 s | 6.7 s | 374 | 3.9 s | 569 | all, in order |

## CPU, memory and throughput

| System | delivered msg/s, average | delivered msg/s, busiest second | MB/s | broker CPU (cores of 3) | broker CPU per message (µs) | broker memory, peak | client CPU, busiest 10 s (of 1) |
|---|---:|---:|---:|---:|---:|---:|---:|
| harness floor (no broker) | 38k | 84k | 7.2 | – | – | – | 0.38 |
| Precog | 38k | 84k | 7.2 | 1.15 | 30 | 3.3 GiB | 0.84 |
| Redpanda | 38k | 84k | 7.2 | 2.21 | 58 | 7.9 GiB | 0.82 |
| Valkey Streams | 38k | 104k | 7.2 | 2.46 | 65 | 9.8 GiB | 0.81 |
| Apache Pulsar | 38k | 84k | 7.2 | 2.59 | 68 | 8.1 GiB | 0.99 ⚠ saturated |
| QuestDB (1 node, 1 copy) | 38k | 103k | 7.2 | 2.72 | 71 | 4.3 GiB | 0.69 |
| Apache Iggy | 38k | 84k | 7.2 | 2.74 | 72 | 8.1 GiB | 0.95 |
| Apache Kafka | 38k | 84k | 7.2 | 2.77 | 73 | 9.9 GiB | 0.92 |
| NATS JetStream | 38k | 84k | 7.2 | 2.81 | 74 | 5.2 GiB | 0.85 |
| RabbitMQ Streams | 38k | 104k | 7.2 | 2.91 | 77 | 9.9 GiB | 0.98 ⚠ saturated |
