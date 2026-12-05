| System | unique msg/s (copies acked / 2), median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores of 2) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (of 2) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Fibre | **203k** | 201k–209k (3 runs) | 41 | 186k | 11% | 203k | 80.3 | 2.2 s | 1.24 | 6.1 | 4.2 GiB | 3,335,906 out of order | 1.53 |
| NATS JetStream | **24k** | 24k–25k (3 runs) | 6 | 19k | 42% | 17k | 2.2 s | 217.8 s | 1.99 | 81.9 | 9.4 GiB | **966,331 missing**, 10 out of order, 85 publishes failed | 1.14 |
