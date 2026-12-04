| System | unique msg/s (copies acked / 2), median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivered, worst run | client CPU, busiest 10 s (of 2) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Fibre | **335k** | 329k–352k (3 runs) | 69 | 273k | 18% | 335k | 147 | 495 | 0.95 | 2.8 | 4.3 GiB | 636 duplicates, 8,617,668 out of order | 1.85 |
| NATS JetStream | **32k** | 31k–34k (3 runs) | 7 | 28k | 51% | 32k | 1.4 s | 52.5 s | 1.98 | 61.9 | 9.5 GiB | **1,670,585 missing**, 3 out of order, 19 publishes failed | 1.10 |
