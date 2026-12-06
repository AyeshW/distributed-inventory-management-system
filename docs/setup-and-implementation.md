# Workstream C — Setup and Implementation

## 1. Implementation overview

The following components have been implemented:

| File | Responsibility |
|---|---|
| gdis/state_machine.py | Inventory operations and deduplication |
| gdis/client.py | Fault-tolerant client |
| gdis/cli.py | Command-line interface |
| tools/loadgen.py | Concurrent workload generation |
| tools/verify.py | Consistency verification |

## 2. Setup

Clone the repository and switch to the implementation branch:

```sh
git clone https://github.com/AyeshW/distributed-inventory-management-system.git
cd distributed-inventory-management-system
git switch feature/state-client-evaluation
```

Create a virtual environment and install the dependencies
as described in the README.

Run the automated tests:

```sh
python -m pytest -q
```

## 3. Implementation details

### State machine

- Supports BUY, CANCEL and ADD_STOCK.
- Prevents negative inventory.
- Deduplicates purchases using order IDs.
- Deduplicates stock additions using request IDs.
- Generates deterministic SHA-256 state hashes.
- Handles CONFIG and NOOP entries without modifying inventory.

### Client

- Automatically discovers the leader.
- Caches the leader ID for subsequent write requests.
- Handles REDIRECT responses.
- Rotates between nodes when communication fails.
- Supports 10 retries with exponential backoff.
- Preserves request and order IDs during retries.

### CLI

Supports buy, cancel, add, get, status, add-voter
and remove-voter commands.

See the README for usage examples.

### Load generator

- Generates concurrent BUY and GET requests.
- Supports configurable workers and request rates.
- Measures throughput and request latency.
- Exports CSV results and JSON summaries.

### Consistency verifier

- Checks inventory conservation.
- Checks non-negative stock.
- Compares replica state hashes.
- Verifies applied log consistency.
- Checks acknowledged purchases against applied logs.

## 4. Integration with Raft

The state machine applies committed log entries through
the existing node interface.

The client communicates using the shared message protocol.
The Raft implementation must provide correct leader information,
commit indexes and applied indexes.

The node STATUS response has been extended with:

- term
- voters
- state_hash

These fields support monitoring and consistency verification.

## 5. Testing status

- 215 automated tests passed.
- Local StubRaft integration test passed.
- 50 concurrent purchases against 10 available items.
- Exactly 10 successful purchases.
- 40 out-of-stock responses.
- Identical final state hashes across all three nodes.

Evidence is available under docs/evidence/stub-smoke/.

Actual Raft consensus, leader failover, dynamic membership
and distributed performance experiments remain to be tested
after integration.