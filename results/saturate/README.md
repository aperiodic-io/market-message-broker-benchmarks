| System | acknowledged msg/s, median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivered, worst run | client CPU, busiest 10 s (of 2) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| harness floor (no broker) | **1,270k** | 1 run | 257 | 1,186k | 9% | 1,270k | 11.7 | 53.9 | – | – | – | all, in order | 1.90 |
| Apache Kafka | **594k** | 540k–602k (3 runs) | 121 | 523k | 31% | 594k | 231 | 1.2 s | 1.62 | 2.7 | 11.6 GiB | all, in order | 1.69 |
| Apache Iggy | **529k** | 523k–530k (3 runs) | 107 | 480k | 30% | 384k | 1.4 s | 30.3 s | 1.73 | 3.3 | 6.3 GiB | **48,605,844 missing** | 1.34 |
| Fibre | **497k** | 471k–501k (3 runs) | 101 | 432k | 14% | 497k | 183 | 1.1 s | 0.91 | 1.8 | 2.9 GiB | all, in order | 1.62 |
| Redpanda | **492k** | 473k–518k (3 runs) | 100 | 388k | 36% | 492k | 247 | 1.5 s | 1.23 | 2.5 | 15.7 GiB | all, in order | 1.47 |
| RabbitMQ Streams | **315k** | 306k–327k (3 runs) | 64 | 277k | 24% | 157k | 24.3 s | 76.0 s | 1.78 | 5.6 | 5.8 GiB | **60,631,257 missing** | 1.82 |
| Apache Pulsar | **143k** | 128k–143k (2 runs) | 30 | – | 43% | 144k | 2.4 s | 51.2 s | 0.72 | 5.0 | 5.1 GiB | **1,065,757 missing**, 145,511 duplicates, 7,113 out of order, 200,000 publishes failed | 1.97 ⚠ saturated |
| QuestDB (1 node, 1 copy) | **132k** | 101k–134k (3 runs) | 27 | 115k | 21% | 132k | 113 | 3.5 s | 1.88 | 14.3 | 3.3 GiB | all, in order | 0.80 |
| Valkey Streams | **86k** | 83k–87k (3 runs) | 18 | 58k | 42% | 62k | 17.4 s | 31.0 s | 1.97 | 22.9 | 8.9 GiB | **8,130,555 missing** | 0.50 |
| NATS JetStream | **69k** | 66k–75k (3 runs) | 14 | 59k | 27% | 63k | 359 | 158.3 s | 1.96 | 28.6 | 7.1 GiB | **8,592,686 missing**, 1 publishes failed | 0.96 |
