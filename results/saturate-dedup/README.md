| System | unique msg/s (copies acked / 2), median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivered, worst run | client CPU, busiest 10 s (of 2) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Precog | **229k** | 211k–242k (3 runs) | 47 | 197k | 18% | 229k | 201 | 585 | 1.00 | 4.4 | 4.2 GiB | 13,800 duplicates, 4,145,374 out of order | 1.72 |
| NATS JetStream | **19k** | 17k–19k (3 runs) | 4 | 14k | 50% | 23k | 1.6 s | 154.1 s | 1.97 | 78.0 | 9.5 GiB | 5,340,423 publishes failed | 1.12 |
