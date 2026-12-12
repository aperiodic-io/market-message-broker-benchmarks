| System | unique msg/s (copies acked / 2), median of runs | range across runs | MB/s | sustained floor (worst 10 s, p5) | variation per second | delivered msg/s (subscriber 0) | e2e p50 (ms) | e2e p99 | broker CPU (cores) | broker CPU per message (µs) | broker memory (RSS), peak | delivery defects, maxima across runs | client CPU, busiest 10 s (cores) |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---:|
| Leader0 | **801k** | 777k–815k (3 runs) | 90 | 698k | 10% | 801k | 73.4 | 184 | 1.87 | 2.3 | 3.7 GiB | all, in order | 4.79 |
| NATS JetStream | **37k** | 34k–37k (3 runs) | 5 | 31k | 51% | 29k | 1.6 s | 119.4 s | 5.22 | 141.6 | 9.5 GiB | **3,912,090 missing**, 4 out of order | 3.41 ⚠ over budget |
