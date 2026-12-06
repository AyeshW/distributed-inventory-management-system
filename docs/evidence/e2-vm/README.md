# E2 - Leader Failure Under Load (Distributed VMs)

## Environment

- Three voting nodes on separate university VMs.
- Client and load generator running on a Windows laptop.
- SSH port forwarding used for client communication.
- Network delay injection disabled.

## Workload

- SKU: Y2
- Initial stock: 2000
- Purchase requests: 1200
- Concurrent workers: 20
- Target request rate: 10 requests/second
- Original leader: n2
- Failure method: SIGKILL
- New leader: n1

## Results

- Successful purchases: 1200/1200
- Lost acknowledged orders: 0
- Final stock: 800
- Elapsed time: 120.036 seconds
- Throughput: 9.997 requests/second
- Mean latency: 139.090 ms
- P50 latency: 106.532 ms
- P95 latency: 169.106 ms
- P99 latency: 973.698 ms
- Maximum latency: 5496.501 ms

## Leader Failure and Recovery

The original leader n2 was forcibly terminated.
Node n1 was elected leader in Raft term 9.

Crash timestamp: 1796568261.029637
Election timestamp: 1796568262.5766602
Approximate election duration: 1.547 seconds.

The replicated log contains Y2 purchases in term 8,
a NOOP at index 909 in term 9, and subsequent Y2
purchases in term 9 from the same workload.

This establishes that the leader transition occurred
during the purchase workload.

The failed node was restarted using its existing
persistent storage and recovered as a follower.

## Consistency Verification

All three nodes reached commit and applied index 1756.

The verifier confirmed:
- All 1200 acknowledged purchases exist in the logs.
- Identical committed log prefixes.
- Identical state hashes.
- Live state matches persisted log replay.
- Inventory conservation.
- Zero verification errors.

## Limitations

Client and VM wall-clock timestamps were inconsistent.
The raw timing analysis is retained for transparency,
but its before/after request counts are unreliable.

The exact client-to-VM clock offset was not established.
Election duration is approximate and assumes synchronized
VM clocks.

The Raft term transition and workload identifiers provide
clock-independent evidence of the leader transition.

This is a single experimental run. The three VMs are not
physically located in different geographic regions.
