| System | acknowledged msg/s, median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (of 2) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| harness floor (no broker) | **1,071k** | 1 run | 217 | 955k | 13% | 1,071k | 1.49 | 50.2 | – | – | – | all, in order | 1.94 |
| Redpanda | **427k** | 420k–433k (3 runs) | 86 | 384k | 10% | 427k | 67.1 | 5.2 s | 1.87 | 4.4 | 7.8 GiB | all, in order | 1.64 |
| Fibre | **383k** | 381k–384k (3 runs) | 78 | 333k | 10% | 383k | 45.1 | 1.6 s | 1.21 | 3.2 | 2.9 GiB | all, in order | 1.26 |
| RabbitMQ Streams | **320k** | 319k–326k (3 runs) | 65 | 291k | 10% | 152k | 21.7 s | 81.9 s | 1.99 | 6.2 | 2.9 GiB | **58,860,826 missing** | 1.72 |
| Apache Iggy | **307k** | 302k–307k (3 runs) | 62 | 268k | 11% | 307k | 36.6 | 781 | 1.98 | 6.4 | 6.6 GiB | all, in order | 1.49 |
| Apache Kafka | **297k** | 295k–303k (3 runs) | 61 | 134k | 27% | 297k | 102 | 7.4 s | 1.94 | 6.5 | 5.2 GiB | all, in order | 1.56 |
| Apache Pulsar | **136k** | 134k–141k (3 runs) | 28 | 116k | 20% | 146k | 561 | 50.4 s | 1.57 | 11.6 | 5.3 GiB | **131 missing**, 267,624 duplicates | 2.00 ⚠ saturated |
| QuestDB (1 node, 1 copy) | **69k** | 69k–70k (3 runs) | 15 | 52k | 20% | 69k | 114 | 6.8 s | 1.99 | 28.6 | 3.4 GiB | all, in order | 0.85 |
| NATS JetStream | **48k** | 45k–49k (3 runs) | 10 | 44k | 35% | 40k | 1.1 s | 209.1 s | 1.99 | 41.1 | 6.1 GiB | **3,717,354 missing**, 2 publishes failed | 0.95 |
| Valkey Streams | **48k** | 47k–49k (3 runs) | 10 | 29k | 36% | 48k | 92.6 | 11.2 s | 1.98 | 41.1 | 7.2 GiB | all, in order | 0.60 |
