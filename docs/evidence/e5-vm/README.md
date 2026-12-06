# E5 - Read Scalability Across University VMs

## Objective
Evaluate read throughput and latency as the number of read replicas
receiving client traffic increases.

## Setup
- Date: 2026-12-06
- Three university VMs
- Three Raft voting nodes
- Up to five non-voting read replicas
- Client workload generated from a Windows laptop through SSH tunnels
- 5000 GET requests per run
- 50 concurrent workers
- SKU Z, expected stock 2000
- No artificial network delay injection
- No concurrent inventory writes

The leader was included in every measured read-target configuration.
Spare nodes n4 and n5 operated as read replicas for the five-replica run.

## Results

| Replicas receiving reads | Throughput (req/s) | Mean latency (ms) | P95 latency (ms) |
|---|---:|---:|---:|
| 0 | 270.859 | 183.674 | 279.544 |
| 1 | 265.504 | 186.832 | 344.380 |
| 2 | 278.705 | 178.086 | 278.827 |
| 3 | 254.661 | 195.540 | 264.127 |
| 5 | 234.375 | 211.974 | 400.188 |

An earlier leader-only baseline achieved 871.515 requests/s.
It was collected before a shutdown and network change and is
therefore reported separately.

## Correctness
All 30000 GET requests across the six benchmark runs returned OK
and the expected stock of 2000.

The earlier baseline returned applied index 4759.
The subsequent five runs returned applied index 4760.

During replica initialization, r2 temporarily returned stock 2958
at applied index 3800, demonstrating that replica reads may be stale
during catch-up. No stale reads were observed in the benchmark CSVs.

## Findings
Read traffic was successfully distributed across up to six endpoints.
Two replicas produced the highest measured throughput in the
comparable runs, approximately 2.9% above the leader-only baseline.

Five replicas produced approximately 13.47% lower throughput.
Sustained read scalability improvement was not demonstrated.

## Limitations
- Eight logical nodes shared only three VMs.
- Client traffic passed through SSH tunnels and a university VPN.
- Only one run per configuration was collected.
- The updated leader-only baseline had r1 running but not receiving
  benchmark traffic.
- Network and resource bottlenecks were not independently isolated.
- The workload was read-only and does not establish read freshness
  guarantees under concurrent writes.
- The deployment was not physically geographically distributed.

## Conclusion
Read replica functionality and correctness were demonstrated.
Performance scalability remains inconclusive under this setup.
