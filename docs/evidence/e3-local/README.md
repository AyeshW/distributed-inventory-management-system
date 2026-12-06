# E3 — Random Crashes and Restarts

## Configuration

- Three local Raft voters
- 1,000 purchase requests
- 20 concurrent client workers
- Target rate: 10 requests per second
- Initial inventory: 2,000 units of SKU Z
- Random seed: 42
- Planned crash cycles: 5
- Executed crash cycles: 3

## Results

All 1,000 purchases succeeded. Two leader elections occurred, and all three nodes eventually converged to commit index 1557 with identical state hashes.

The final inventory was 1,000 units. No acknowledged purchases were lost, and the consistency verifier reported no errors.

## Performance

| Metric | Result |
|---|---:|
| Throughput | 10.002 requests/s |
| Mean latency | 475.005 ms |
| P50 latency | 56.443 ms |
| P95 latency | 83.558 ms |
| P99 latency | 21,399.282 ms |
| Maximum latency | 21,480.9 ms |

## Limitations

The automated crash script terminated during the third recovery check. Consequently, only three of the five planned crash cycles were executed.

Although final consistency verification passed, the cause of the recovery-check timeout requires further investigation.

This experiment was performed locally without injected network delays and does not constitute a geographically distributed performance evaluation.