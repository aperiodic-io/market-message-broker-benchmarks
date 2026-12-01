## Latency

| System | e2e p50 (ms) | e2e p99 | e2e p99.9 | e2e max | p99, calm minutes | p99, cascade minutes | publish ack p99 | delivered |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| harness floor (no broker) | 0.11 | 0.63 | 4.09 | 141 | 0.79 | 0.46 | 0.43 | all, in order |
| Precog | 1.62 | 8.00 | 47.5 | 200 | 9.57 | 7.74 | n/a | all, in order |
| Apache Kafka | 5.05 | 40.8 | 69.6 | 187 | 19.8 | 45.2 | 39.9 | all, in order |
| Solace PubSub+ Standard (HA) | 3.13 | 45.1 | 488 | 911 | 32.1 | 39.0 | 175 | all, in order |

## CPU, memory and throughput

| System | delivered msg/s, average | delivered msg/s, busiest second | MB/s | broker CPU (cores of 3) | broker CPU per message (µs) | broker memory, peak | client CPU, busiest 10 s (of 1) |
|---|---:|---:|---:|---:|---:|---:|---:|
| harness floor (no broker) | 4.6k | 9.0k | 1.3 | – | – | – | 0.22 |
| Precog | 4.6k | 9.0k | 1.3 | 0.77 | 165 | 3.1 GiB | 0.51 |
| Solace PubSub+ Standard (HA) | 4.6k | 9.3k | 1.3 | 1.75 | 378 | 4.4 GiB | 0.71 |
| Apache Kafka | 4.6k | 9.3k | 1.3 | 2.37 | 511 | 6.9 GiB | 0.80 |
