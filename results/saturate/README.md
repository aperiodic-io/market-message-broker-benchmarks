| System | acknowledged msg/s, median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (cores) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| harness floor (no broker) | **1,446k** | 1 run | 305 | 1,384k | 8% | 1,446k | 34.3 | 56.8 | – | – | – | all, in order | 3.40 |
| Leader0 | **1,374k** | 1,320k–1,377k (3 runs) | 289 | 1,245k | 9% | 1,374k | 136 | 317 | 3.25 | 2.4 | 0.7 GiB | all, in order | 4.96 |
| Apache Iggy | **1,045k** | 951k–1,047k (3 runs) | 220 | 937k | 23% | 997k | 78.5 | 13.8 s | 4.89 | 4.7 | 3.9 GiB | **30,702,503 missing**, 15,777,507 publishes failed | 3.75 |
| Apache Kafka | **1,030k** | 1,027k–1,043k (3 runs) | 217 | 924k | 13% | 1,030k | 182 | 390 | 3.32 | 3.2 | 2.5 GiB | all, in order | 3.38 |
| Redpanda | **926k** | 925k–937k (3 runs) | 196 | 844k | 8% | 927k | 132 | 968 | 2.93 | 3.2 | 5.5 GiB | all, in order | 3.55 ⚠ over budget |
| RabbitMQ Streams | **830k** | 824k–832k (3 runs) | 175 | 766k | 8% | 584k | 7.5 s | 26.5 s | 5.76 | 6.9 | 0.8 GiB | **126,947,540 missing** | 5.58 |
| QuestDB (1 node, 1 copy) | **421k** | 414k–426k (3 runs) | 89 | 370k | 16% | 335k | 17.9 s | 102.0 s | 5.92 | 14.0 | 1.5 GiB | **12,717,025 missing** | 3.19 |
| Valkey Streams | **104k** | 103k–105k (3 runs) | 22 | – | 44% | 97k | 9.9 s | 20.2 s | 3.49 | 21.9 | 7.8 GiB | **3,810,366 missing**, 18,352,569 publishes failed | 1.61 |
| NATS JetStream | **76k** | 59k–90k (3 runs) | 16 | 66k | 27% | 60k | 821 | 150.3 s | 5.37 | 70.7 | 4.3 GiB | **8,725,510 missing** | 3.26 ⚠ over budget |
| Apache Pulsar | **40k** | 40k–46k (3 runs) | 9 | 34k | 20% | 16k | 14.0 s | 342.6 s | 5.87 | 146.2 | 3.1 GiB | **9,593,369 missing** | 2.83 |
