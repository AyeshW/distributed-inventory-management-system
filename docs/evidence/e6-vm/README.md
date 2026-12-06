# E6 - Dynamic Membership and Recovery

## Objective
Evaluate dynamic voter promotion from three to five voters
and verify inventory consistency across voters and read replicas.

## Environment
- Three university VMs
- Initially three voters and five read replicas, including two spare nodes
- Python client running on a Windows laptop through SSH tunnels
- Network delay injection disabled

## Promotion results
| Node | Promotion time | Result |
|------|---------------|--------|
| n4 | 421.36 ms | OK |
| n5 | 349.50 ms | OK |

Both promotions completed successfully, resulting in five
voters and three read replicas.

## Concurrent purchase workload
- Initial E6 inventory: 10
- Purchase requests: 50
- Concurrent workers: 50
- Successful purchases: 10
- Out-of-stock rejections: 40
- Unknown outcomes: 0
- Final inventory: 0
- Throughput: 72.841 requests/s
- Mean latency: 570.027 ms
- P95 latency: 665.936 ms

## Recovery and verification
Unexpected SSH interruptions and process shutdowns occurred
after the workload. Missing nodes were restarted using their
existing persistent storage.

Both promoted voters retained their voter roles after restart.
All eight nodes converged at commit and applied index 4816.

All eight persistent logs had identical SHA-256 hashes.
Replayed and live state hashes matched on every node.

The verifier confirmed:
- All 10 acknowledged E6 purchases were preserved.
- Inventory conservation held.
- Final E6 inventory was zero.
- All eight nodes had consistent state.
- Zero verification errors.

## Limitations
- Promotion timings include CLI startup and network overhead.
- Initial replica catch-up duration was not measured.
- Availability during promotion was not tested under load.
- Unexpected interruptions were not controlled fault injections.
- The cause of the process shutdowns was not established.
- Results represent a single run on three university VMs.

## Conclusion
Dynamic promotion and persistent recovery were successful.
Inventory consistency and acknowledged purchase preservation
were verified across all eight nodes.
