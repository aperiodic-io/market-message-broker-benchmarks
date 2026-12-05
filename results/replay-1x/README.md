## Latency

| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, spike minutes | publish ack p99 | delivered |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| harness floor (no broker) | 0.08 | 0.29 | 1.60 | 10.0 | 0.23 | 0.28 | 0.14 | all, in order |
| Redpanda | 5.22 | 18.8 | 39.8 | 769 | 8.77 | 20.0 | 17.9 | all, in order |
| Fibre | 4.02 | 24.8 | 43.7 | 157 | 3.94 | 27.1 | 38.1 | all, in order |
| Apache Iggy | 8.29 | 30.4 | 55.6 | 687 | 20.5 | 31.2 | 27.8 | all, in order |
| Apache Kafka | 21.4 | 64.9 | 113 | 402 | 34.4 | 58.6 | 62.9 | all, in order |
| QuestDB (1 node, 1 copy) | 45.9 | 215 | 528 | 1.0 s | 142 | 221 | 40.0 | all, in order |
| Apache Pulsar | 38.4 | 381 | 606 | 773 | 89.0 | 373 | 364 | all, in order |
| Valkey Streams | 14.8 | 5.7 s | 6.5 s | 6.7 s | 24.4 | 5.2 s | 5.7 s | all, in order |
| NATS JetStream | 99.5 | 17.1 s | 28.5 s | 31.4 s | 27.9 | 2.7 s | 1.4 s | all, in order |
| RabbitMQ Streams | 51.9 s | 264.0 s | 272.4 s | 274.2 s | 281 | 218.6 s | 91.6 | all, in order |

## CPU, memory and throughput

| System | delivered msg/s, average | delivered msg/s, busiest second | MB/s | broker CPU (cores of 3) | broker CPU per message (µs) | broker memory, peak | client CPU, busiest 10 s (of 1) |
|---|---:|---:|---:|---:|---:|---:|---:|
| harness floor (no broker) | 38k | 84k | 7.2 | – | – | – | 0.38 |
| Fibre | 38k | 84k | 7.2 | 1.23 | 32 | 11.4 GiB | 0.94 |
| Valkey Streams | 38k | 95k | 7.2 | 2.35 | 62 | 18.6 GiB | 0.69 |
| Redpanda | 38k | 84k | 7.2 | 2.43 | 64 | 9.4 GiB | 0.94 |
| Apache Pulsar | 38k | 88k | 7.2 | 2.50 | 66 | 23.0 GiB | 1.00 ⚠ saturated |
| Apache Iggy | 38k | 84k | 7.2 | 2.89 | 76 | 12.1 GiB | 0.99 ⚠ saturated |
| NATS JetStream | 38k | 96k | 7.2 | 2.95 | 78 | 13.0 GiB | 0.91 |
| Apache Kafka | 38k | 84k | 7.2 | 2.95 | 78 | 12.7 GiB | 0.97 ⚠ saturated |
| QuestDB (1 node, 1 copy) | 38k | 88k | 7.2 | 2.98 | 78 | 10.4 GiB | 0.84 |
| RabbitMQ Streams | 25k | 59k | 7.2 | 2.98 | 78 | 24.5 GiB | 0.99 ⚠ saturated |
