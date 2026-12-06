# E1 - Distributed Concurrent Purchases

Date: 2026-12-06
Code revision: 39e0d8a

## Objective

Verify that concurrent purchases cannot oversell inventory
in a distributed Raft cluster.

## Environment

- Three separate University of Helsinki virtual machines
- Three Raft voting nodes
- Windows laptop as external client
- SSH port forwarding through the university gateway
- 409 automated tests passed on each VM
- Network delay injection disabled

## Workload

- Initial stock: 10 units of SKU X
- Purchase requests: 50
- Concurrent workers: 50
- Quantity per purchase: 1

## Results

| Metric | Value |
|---|---:|
| Successful purchases | 10 |
| Out-of-stock responses | 40 |
| Unknown outcomes | 0 |
| Errors | 0 |
| Execution time (s) | 0.527 |
| Request throughput (req/s) | 94.875 |
| Successful purchases/s | 18.975 |
| Mean latency (ms) | 448.213 |
| P50 latency (ms) | 466.987 |
| P95 latency (ms) | 493.265 |
| P99 latency (ms) | 500.090 |
| Final stock | 0 |

## Consistency verification

All three nodes reached commit and applied index 52.
All three nodes had identical state hashes.
Live state matched replayed state on every node.
All 10 acknowledged purchases were verified.
No inventory invariant violations were detected.

Verification result: PASSED.

## Limitations

This is a single experimental run. Client latency includes
SSH tunnelling overhead. The three VMs are separate machines
but do not represent physically separate geographic regions.
