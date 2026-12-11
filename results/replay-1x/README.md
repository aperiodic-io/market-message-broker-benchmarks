## Latency

| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, spike minutes | publish ack p99 | delivered |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| harness floor (no broker) | 0.08 | 0.32 | 1.40 | 9.95 | 0.26 | 0.25 | 0.13 | all, in order |
| Leader0 | 2.04 | 9.37 | 16.4 | 44.2 | 3.65 | 9.82 | 10.8 | all, in order |
| Apache Iggy | 4.28 | 12.6 | 21.2 | 103 | 9.54 | 13.0 | 11.6 | all, in order |
| Redpanda | 7.09 | 19.5 | 27.9 | 62.8 | 12.6 | 20.0 | 20.5 | all, in order |
| Apache Kafka | 16.7 | 35.7 | 49.7 | 109 | 30.3 | 36.2 | 34.9 | all, in order |
| QuestDB (1 node, 1 copy) | 37.7 | 449 | 913 | 2.1 s | 338 | 469 | 6.42 | all, in order |
| Valkey Streams | 2.75 | 1.8 s | 3.2 s | 3.6 s | 74.4 | 1.6 s | 1.9 s | all, in order |
| NATS JetStream, 512 MiB stream | 30.4 | 184.3 s | 231.1 s | 236.5 s | 17.5 | 155.2 s | 2.3 s | all, in order |
| RabbitMQ Streams | 118 | 227.8 s | 240.4 s | 242.6 s | 110 | 178.5 s | 390 | all, in order |
| NATS JetStream | 82.2 | 96.6 s | 127.2 s | 130.0 s | 20.4 | 122.9 s | 3.3 s | **4,078,205 missing** |
| Apache Pulsar | 101 | 600.3 s | 600.3 s | 600.3 s | 600.3 s | 422.6 s | 18.4 s | **6,475,516 missing**, 2,319 duplicates, 9,857,766 publishes failed |

## CPU, memory and throughput

| System | delivered msg/s, average | delivered msg/s, busiest second | MB/s | broker CPU (cores) | broker CPU per message (µs) | broker memory, peak | client CPU, busiest 10 s (cores) |
|---|---:|---:|---:|---:|---:|---:|---:|
| harness floor (no broker) | 38k | 84k | 7.4 | – | – | – | 0.76 |
| Valkey Streams | 38k | 133k | 7.4 | 2.63 | 69 | 11.5 GiB | 1.19 |
| Leader0 | 38k | 84k | 7.4 | 2.79 | 73 | 10.2 GiB | 2.14 |
| Redpanda | 38k | 84k | 7.4 | 2.97 | 78 | 9.6 GiB | 2.39 |
| Apache Kafka | 38k | 84k | 7.4 | 4.56 | 120 | 13.0 GiB | 2.59 |
| NATS JetStream | 31k | 92k | 7.4 | 5.22 | 137 | 13.0 GiB | 2.83 |
| NATS JetStream, 512 MiB stream | 36k | 88k | 7.4 | 5.23 | 137 | 13.0 GiB | 2.89 |
| Apache Iggy | 38k | 84k | 7.4 | 5.57 | 146 | 13.0 GiB | 2.86 |
| Apache Pulsar | 16k | 31k | 7.4 | 5.74 | 151 | 11.9 GiB | 3.42 ⚠ over budget |
| RabbitMQ Streams | 31k | 58k | 7.4 | 5.94 | 156 | 13.0 GiB | 3.63 ⚠ over budget |
| QuestDB (1 node, 1 copy) | 38k | 98k | 7.4 | 5.95 | 156 | 11.2 GiB | 2.38 |
