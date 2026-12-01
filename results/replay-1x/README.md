| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, cascade minutes | publish ack p99 | delivered | broker CPU (cores of 3) | client CPU, busiest 10 s (of 1) |
|---|---:|---:|---:|---:|---:|---:|---:|---|---:|---:|
| harness floor (no broker) | 0.04 | 0.24 | 2.54 | 42.6 | 0.19 | 0.22 | 0.11 | all, in order | – | 0.38 |
| Precog | 1.55 | 26.5 | 176 | 594 | 3.97 | 37.2 | n/a | all, in order | 1.15 | 0.84 |
| Apache Kafka | 12.9 | 54.5 | 149 | 500 | 40.9 | 59.4 | 53.0 | all, in order | 2.77 | 0.92 |
| Redpanda | 2.91 | 110 | 308 | 599 | 8.06 | 125 | 110 | all, in order | 2.21 | 0.82 |
| Apache Pulsar | 22.0 | 234 | 440 | 761 | 119 | 268 | 186 | all, in order | 2.59 | 0.99 ⚠ saturated |
| NATS JetStream | 11.0 | 279 | 710 | 1.9 s | 23.1 | 326 | 506 | all, in order | 2.81 | 0.85 |
| QuestDB (1 node, 1 copy) | 40.0 | 294 | 766 | 1.2 s | 132 | 396 | 69.6 | all, in order | 2.72 | 0.69 |
| Valkey Streams | 0.87 | 371 | 1.4 s | 1.8 s | 13.9 | 201 | 439 | all, in order | 2.46 | 0.81 |
| RabbitMQ Streams | 169 | 4.6 s | 6.1 s | 6.7 s | 374 | 3.9 s | 569 | all, in order | 2.91 | 0.98 ⚠ saturated |
