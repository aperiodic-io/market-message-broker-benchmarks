| System | acknowledged msg/s, median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (cores) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| harness floor (no broker) | **1,313k** | 1 run | 277 | 1,252k | 9% | 1,313k | 25.6 | 59.7 | – | – | – | all, in order | 3.56 ⚠ over budget |
| Apache Kafka | **1,018k** | 989k–1,023k (3 runs) | 215 | 928k | 11% | 1,018k | 182 | 404 | 3.39 | 3.3 | 5.0 GiB | all, in order | 3.75 ⚠ over budget |
| Apache Iggy | **1,017k** | 858k–1,019k (3 runs) | 215 | 913k | 14% | 923k | 74.6 | 13.6 s | 5.12 | 5.0 | 7.6 GiB | **37,152,302 missing**, 49,669,658 publishes failed | 4.13 ⚠ over budget |
| Redpanda | **926k** | 925k–937k (3 runs) | 196 | 844k | 8% | 927k | 132 | 968 | 2.93 | 3.2 | 7.9 GiB | all, in order | 3.55 ⚠ over budget |
| RabbitMQ Streams | **856k** | 856k–859k (3 runs) | 180 | 798k | 7% | 469k | 6.0 s | 26.9 s | 5.77 | 6.7 | 3.2 GiB | **133,112,468 missing** | 5.50 ⚠ over budget |
| QuestDB (1 node, 1 copy) | **419k** | 408k–419k (3 runs) | 88 | 361k | 15% | 320k | 26.5 s | 122.4 s | 5.92 | 14.1 | 4.0 GiB | **16,677,139 missing** | 3.38 ⚠ over budget |
| Leader0 | **129k** | 74k–247k (3 runs) | 28 | 32k | 99% | 5.6k | 0.00 | 0.00 | 1.84 | 14.2 | 6.1 GiB | **88,417,518 missing** | 1.38 |
| Valkey Streams | **104k** | 103k–105k (3 runs) | 22 | – | 44% | 97k | 9.9 s | 20.2 s | 3.49 | 21.9 | 10.1 GiB | **3,810,366 missing**, 18,352,569 publishes failed | 1.61 |
| NATS JetStream | **76k** | 59k–90k (3 runs) | 16 | 66k | 27% | 60k | 821 | 150.3 s | 5.37 | 70.7 | 6.7 GiB | **8,725,510 missing** | 3.26 ⚠ over budget |
| Apache Pulsar | **40k** | 40k–46k (3 runs) | 9 | 34k | 20% | 16k | 14.0 s | 342.6 s | 5.87 | 146.2 | 5.3 GiB | **9,593,369 missing** | 2.83 |
