# E3 - Random Crash and Recovery (Distributed VMs)

## Environment

- Date: 2026-12-06
- Three university VMs running Raft voters
- Windows client connected through SSH forwarding
- Network delay injection disabled
- Persistent storage retained during restarts

## Workload

- SKU: Z
- Initial stock: 5000
- Purchase requests: 3000
- Concurrent workers: 20
- Target request rate: 10 requests/second
- Random seed: 42
- Planned crash sequence: n3, n1, n1, n2, n1
- Failure injection performed manually using SIGKILL

## Results

| Metric | Result |
|---|---:|
| Total requests | 3000 |
| Successful purchases | 3000 |
| Lost acknowledged purchases | 0 |
| Final stock | 2000 |
| Duration (seconds) | 300.039 |
| Throughput (requests/s) | 9.999 |
| Mean latency (ms) | 73.112 |
| p50 latency (ms) | 39.850 |
| p95 latency (ms) | 129.844 |
| p99 latency (ms) | 174.292 |
| Maximum latency (ms) | 3506.377 |
| Final commit index | 4759 |
| Final applied index | 4759 |
| Verification errors | 0 |

## Leadership transitions

The observed leadership sequence was n1, n2, n3.

The replicated log contains:

- Term 9: 1948 BUY entries and one ADD_STOCK entry.
- Term 10: election NOOP at index 3706 and 1052 BUY entries.
- Term 11: election NOOP at index 4759.

The purchase workload continued across the transition
from term 9 to term 10.

The term 11 election entry follows the final purchase
entry in the committed log.

## Correctness verification

All 3000 acknowledged purchases were independently
verified against the replicated logs.

All three voters converged to commit and applied
index 4759 with identical state hashes.

Final stock was 2000 on every voter.

The verifier reported no errors.

## Limitations

Failures were injected manually rather than using
the original automated crash script.

The exact number of completed crash cycles has not
been independently established from the saved evidence.

The second leadership transition occurred after the
final BUY entry in the committed log.

Cross-machine timestamp discrepancies prevent precise
client-to-server timing comparisons.

This is a single experimental run across three
university VMs, not physically separated regions.

## Conclusion

The correctness verification passed. No acknowledged
purchases were lost, inventory was conserved, and
all three voters converged after recovery.

Full completion of the planned five-cycle failure
schedule remains unverified.
