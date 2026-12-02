| System | acknowledged msg/s | MB/s | delivered msg/s (subscriber 0) | quietest second | e2e p50 at saturation (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivered | client CPU, busiest 10 s (of 2) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| harness floor (no broker) | **1,299k** | 263 | 1,299k | 560k | 9.94 | 49.0 | – | – | – | all, in order | 1.96 ⚠ saturated |
| Apache Kafka | **669k** | 136 | 669k | 172k | 116 | 645 | 1.57 | 2.4 | 5.9 GiB | all, in order | 1.66 |
| Precog | **594k** | 121 | 594k | 145k | 142 | 562 | 0.75 | 1.3 | 3.0 GiB | all, in order | 1.60 |
| Redpanda | **538k** | 110 | 538k | 39k | 110 | 1.0 s | 1.16 | 2.2 | 7.9 GiB | all, in order | 1.45 |
| RabbitMQ Streams | **347k** | 71 | 348k | 43k | 4.0 s | 37.9 s | 1.86 | 5.4 | 3.0 GiB | **5,762,879 missing** | 1.82 |
| Apache Pulsar | **197k** | 40 | 163k | 129k | 3.0 s | 54.2 s | 1.26 | 6.4 | 5.1 GiB | 142,381 duplicates | 1.95 ⚠ saturated |
| QuestDB (1 node, 1 copy) | **154k** | 31 | 154k | 4.9k | 118 | 2.2 s | 1.88 | 12.1 | 3.4 GiB | all, in order | 1.17 |
| Valkey Streams | **76k** | 16 | 76k | 15k | 534 | 6.2 s | 1.96 | 25.8 | 7.3 GiB | all, in order | 0.78 |
| NATS JetStream | **63k** | 14 | 56k | 9.5k | 601 | 76.7 s | 1.98 | 31.1 | 6.9 GiB | **786,698 missing**, 3 publishes failed | 0.85 |
| Solace PubSub+ Standard (HA) | **10k** | 2 | 10k | 9.3k | 210 | 1.7 s | 0.80 | 79.2 | 3.9 GiB | all, in order | 0.47 |
