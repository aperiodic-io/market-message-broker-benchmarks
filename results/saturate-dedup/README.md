| System | unique msg/s (copies acked / 2), median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (cores) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Leader0 | **541k** | 540k–543k (3 runs) | 62 | 480k | 9% | 541k | 105 | 215 | 1.25 | 2.3 | 4.0 GiB | all, in order | 3.40 |
| NATS JetStream | **37k** | 34k–37k (3 runs) | 5 | 31k | 51% | 29k | 1.6 s | 119.4 s | 5.22 | 141.6 | 9.5 GiB | **3,912,090 missing**, 4 out of order | 3.41 ⚠ over budget |
