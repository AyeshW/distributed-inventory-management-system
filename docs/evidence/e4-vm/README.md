# E4 - Write Performance with 3 and 5 Voters

## Objective

Evaluate write throughput and latency when changing the
Raft voting membership from five to three voters under
simulated inter-region network delays.

## Experimental Setup

- Three university VMs hosting eight node processes.
- Network delay injection enabled.
- EU-AM delay: 45 ms.
- EU-AP delay: 75 ms.
- AM-AP delay: 145 ms.
- Same-region delay: 0 ms.
- Leader: n1 throughout both benchmarks.
- 1000 BUY requests per benchmark.
- 50 concurrent workers.
- Initial stock: 2000 units per SKU.
- Quantity per purchase: 1.
- Random seed: 42.
- No request rate limit.

The five-voter benchmark was executed first. Nodes n5
and n4 were then demoted to read replicas before the
three-voter benchmark.

## Results

| Metric | 3 voters | 5 voters |
|---|---:|---:|
| Successful purchases | 1000 | 1000 |
| Throughput (req/s) | 17.494 | 17.562 |
| Mean latency (ms) | 2785.133 | 2777.313 |
| P50 latency (ms) | 2863.050 | 2851.421 |
| P95 latency (ms) | 2946.421 | 2927.567 |
| P99 latency (ms) | 2994.656 | 2964.802 |
| Maximum latency (ms) | 3035.886 | 3009.394 |
| Final stock | 1000 | 1000 |
| Verification | PASS | PASS |

## Correctness Verification

Both workloads passed persistent-log and live-state
verification.

- All 2000 acknowledged purchases were found in the
  committed logs.
- All eight nodes converged at commit index 6821.
- All eight nodes reported identical state hashes.
- Both experimental SKUs retained exactly 1000 units.
- All eight persistent logs were byte-for-byte identical.
- Inventory conservation checks passed.
- No verification errors were reported.

Final state hash:

6bcba374e1135f25950c2abc662e7367a342379e766ce4c70ed5b5339cde843b

Persistent log SHA256:

CA52BA8496AE3A0071E1BE553B9B0C09F2696622E37FFEB94D355F2443BC5F5A

## Interpretation

Five voters achieved approximately 0.39% higher
throughput than three voters. Mean and percentile
latencies were also very similar.

No meaningful performance difference was observed
between the two configurations in this experiment.

Both configurations maintained inventory correctness
and acknowledged-order durability.

## Limitations

- Only one benchmark run per configuration.
- No statistical significance can be established.
- The VMs are not physically geographically distributed.
- Inter-region delays were simulated by the transport.
- The load generator shared VM1 with server processes.
- The total number of node processes remained eight,
  while voting and read-replica membership changed.
- No controlled zero-delay baseline was measured.
- Transport queueing and shared resources may have
  influenced performance, but their individual effects
  were not isolated.

## Evidence

- cluster.e4.json: experimental network configuration.
- e4-five.csv: five-voter request records.
- e4-three.csv: three-voter request records.
- *.summary.json: benchmark performance summaries.
- *.verification.json: correctness verification reports.
- e4-final-status.txt: final cluster membership and indices.
- e4-final-stock.txt: final stock readings from all nodes.
- logs/: persistent logs from all eight nodes.
- log-hashes.csv: SHA256 hashes of persistent logs.
