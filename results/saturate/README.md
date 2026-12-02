| System | acknowledged msg/s, median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivered, worst run | client CPU, busiest 10 s (of 2) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| harness floor (no broker) | **1,247k** | 1 run | 253 | 1,181k | 6% | 1,247k | 16.2 | 57.2 | – | – | – | all, in order | 1.90 |
| Apache Kafka | **596k** | 584k–597k (3 runs) | 122 | 474k | 31% | 596k | 178 | 976 | 1.60 | 2.7 | 11.6 GiB | all, in order | 1.64 |
| Apache Iggy | **511k** | 508k–530k (3 runs) | 104 | 437k | 23% | 499k | 371 | 24.4 s | 1.81 | 3.5 | 11.7 GiB | **8,601,467 missing** | 1.52 |
| Redpanda | **474k** | 472k–511k (3 runs) | 97 | 400k | 39% | 474k | 252 | 1.6 s | 1.17 | 2.5 | 8.0 GiB | all, in order | 1.48 |
| Precog | **396k** | 389k–427k (3 runs) | 80 | 331k | 19% | 396k | 182 | 1.8 s | 0.96 | 2.4 | 2.9 GiB | all, in order | 1.51 |
| RabbitMQ Streams | **276k** | 246k–283k (3 runs) | 56 | 229k | 20% | 266k | 11.2 s | 35.7 s | 1.88 | 6.8 | 3.1 GiB | **15,003,149 missing** | 1.84 |
| Precog (single-threaded runtime) | **229k** | 184k–297k (3 runs) | 47 | 116k | 34% | 229k | 297 | 4.2 s | 0.66 | 2.9 | 2.8 GiB | all, in order | 1.38 |
| Apache Pulsar | **142k** | 133k–152k (3 runs) | 29 | 126k | 28% | 136k | 1.7 s | 67.8 s | 1.11 | 7.8 | 5.2 GiB | 255,540 duplicates | 1.95 ⚠ saturated |
| QuestDB (1 node, 1 copy) | **81k** | 77k–85k (3 runs) | 17 | 64k | 24% | 81k | 118 | 5.7 s | 1.88 | 23.4 | 3.4 GiB | all, in order | 0.72 |
| Valkey Streams | **64k** | 64k–67k (3 runs) | 13 | 38k | 41% | 46k | 22.2 s | 43.3 s | 1.96 | 30.6 | 8.0 GiB | **5,942,185 missing** | 0.46 |
| NATS JetStream | **53k** | 48k–62k (3 runs) | 11 | 46k | 37% | 34k | 6.6 s | 177.9 s | 1.96 | 36.7 | 12.3 GiB | **3,384,458 missing**, 31 publishes failed | 0.80 |
| Solace PubSub+ Standard (HA) | **10k** | 1 run | 2 | 10.0k | 2% | 10k | 195 | 2.5 s | 1.06 | 105.8 | 4.0 GiB | all, in order | 0.60 |
