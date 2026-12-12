## Latency

| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, spike minutes | publish ack p99 | delivered |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| harness floor (no broker) | 0.08 | 0.32 | 1.30 | 7.38 | 0.27 | 0.26 | 0.13 | all, in order |
| Leader0 | 2.09 | 9.75 | 16.7 | 41.7 | 3.58 | 11.0 | 11.2 | all, in order |
| Apache Iggy | 4.21 | 12.3 | 21.7 | 118 | 9.60 | 12.5 | 11.6 | all, in order |
| Redpanda | 7.09 | 19.5 | 27.9 | 62.8 | 12.6 | 20.0 | 20.5 | all, in order |
| Apache Kafka | 16.4 | 34.2 | 46.4 | 106 | 31.1 | 34.8 | 33.4 | all, in order |
| QuestDB (1 node, 1 copy) | 36.5 | 492 | 881 | 2.0 s | 295 | 520 | 6.23 | all, in order |
| Valkey Streams | 2.75 | 1.8 s | 3.2 s | 3.6 s | 74.4 | 1.6 s | 1.9 s | all, in order |
| RabbitMQ Streams | 103 | 172.5 s | 183.1 s | 185.3 s | 126 | 60.6 s | 349 | all, in order |
| NATS JetStream, 512 MiB stream | 30.4 | 184.3 s | 231.1 s | 236.5 s | 17.5 | 155.2 s | 2.3 s | all, in order |
| NATS JetStream | 82.2 | 96.6 s | 127.2 s | 130.0 s | 20.4 | 122.9 s | 3.3 s | **4,078,205 missing** |
| Apache Pulsar | 101 | 600.3 s | 600.3 s | 600.3 s | 600.3 s | 422.6 s | 18.4 s | **6,475,516 missing**, 2,319 duplicates, 9,857,766 publishes failed |

## CPU, memory and throughput

| System | broker CPU (cores, of 6) | broker CPU per message (µs) | broker memory (RSS), peak | client CPU, busiest 10 s (cores) | delivered msg/s, average |
|---|---:|---:|---:|---:|---:|
| harness floor (no broker) | – | – | – | 0.70 | 38k |
| Valkey Streams | 2.63 | 69 | 7.5 GiB | 1.19 | 38k |
| Leader0 | 2.78 | 73 | 0.7 GiB | 2.12 | 38k |
| Redpanda | 2.97 | 78 | 5.5 GiB | 2.39 | 38k |
| Apache Kafka | 4.58 | 120 | 2.9 GiB | 2.54 | 38k |
| NATS JetStream | 5.22 | 137 | 3.6 GiB | 2.83 | 31k |
| NATS JetStream, 512 MiB stream | 5.23 | 137 | 3.0 GiB | 2.89 | 36k |
| Apache Iggy | 5.55 | 146 | 3.6 GiB | 2.77 | 38k |
| Apache Pulsar | 5.74 | 151 | 3.2 GiB | 3.42 ⚠ over budget | 16k |
| RabbitMQ Streams | 5.94 | 156 | 0.4 GiB | 3.54 | 36k |
| QuestDB (1 node, 1 copy) | 5.95 | 156 | 0.9 GiB | 2.30 | 38k |
