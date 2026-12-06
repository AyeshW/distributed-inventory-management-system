# Geo-Distributed Inventory Service (gdis)

Group project for the Distributed Systems course (CSM13001), University of Helsinki, group 2.

Several nodes keep a replicated inventory (SKU -> stock) and use Raft, to agree on the order of every BUY, CANCEL and ADD_STOCK request.
Because every node applies the same commands in the same order, an item is never sold more times than there is stock, even when nodes crash.
Three voting nodes form the Raft group, and read replicas copy the log to answer GET requests without taking part in elections.

## Setup

Requires Python 3.10 or newer.

```sh
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pytest
```

The nodes use only the standard library; pytest and matplotlib are needed for the tests and experiments.

## Running a local cluster

The local cluster uses `config/cluster.local.json`: voters n1, n2 and n3, spares n4 and n5,
and read replicas r1, r2 and r3, all on 127.0.0.1.

### Raft cluster

Start voters n1-n3 and read replicas r1-r3 in the background, check them, and stop them:

```sh
scripts/run_local.sh --clean
python -m gdis.cli --config config/cluster.local.json status
scripts/stop_local.sh
```

`--clean` starts a fresh cluster: it deletes the data and logs of every node in the config
that is not running, spares and read replicas included. Naming nodes starts or stops only
those, for example `scripts/run_local.sh n4` or `scripts/stop_local.sh n1`;
`scripts/run_local.sh --clean n4` deletes only n4's data before starting it.

Each node writes:

- `logs/<node_id>.log`: the event log, one JSON object per line (elections, appended,
  committed and applied entries, role changes)
- `logs/<node_id>.out`: Python output and tracebacks, normally empty
- `data/<node_id>/log.jsonl` and `data/<node_id>/state.json`: the Raft log, and the
  current term and vote

A node can also run in the foreground in its own terminal. Its role comes from the config
(voter, spare or read replica):

```sh
python -m gdis.node --id n1 --config config/cluster.local.json
```

Follow the logs while sending requests:

```sh
tail -f logs/n*.log
tail -f logs/n*.log | grep --line-buffered -E 'became_leader|stepped_down|role_change'
```

#### Leader failure

```sh
python -m gdis.cli --config config/cluster.local.json status   # find the leader, say n1
scripts/stop_local.sh n1
python -m gdis.cli --config config/cluster.local.json status   # new leader within about 3 s
scripts/run_local.sh n1                                        # n1 rejoins as a follower
```

#### Adding and removing a voter

A spare starts as a read replica, sends JOIN to the voters and copies the log from the
leader. Once it is at most 10 entries behind, the leader accepts it as a voter; the node
switches to follower when the CONFIG entry reaches it. The client takes the address from
the config.

```sh
scripts/run_local.sh n4
python -m gdis.cli --config config/cluster.local.json add-voter n4
python -m gdis.cli --config config/cluster.local.json remove-voter n4
```

`NOT_CAUGHT_UP` means the spare is not running or has not caught up yet (also briefly after
a leader change, until it sends JOIN again); retry after a second or two. Changes happen one
at a time (`CHANGE_IN_PROGRESS` while one is uncommitted), and the cluster never goes below
three voters (`TOO_FEW_VOTERS`).

#### Consistency check

After a load run (see [Load generator](#load-generator)), the verifier replays each node's
log and compares the result across nodes:

```sh
python -m tools.verify --config config/cluster.local.json --nodes n1 n2 n3 r1 r2 r3 --log-root data --csv results/smoke.csv
```

### StubRaft (preliminary testing)

For preliminary testing with StubRaft, start each node in a
separate terminal:

```sh
python -m gdis.node --id n1 --config config/cluster.local.json --stub-raft --state-dir data/smoke/n1
python -m gdis.node --id r1 --config config/cluster.local.json --read-replica --state-dir data/smoke/r1
python -m gdis.node --id r2 --config config/cluster.local.json --read-replica --state-dir data/smoke/r2
```

Check the cluster status:

```sh
python -m gdis.cli --config config/cluster.local.json status
```

This setup is intended for preliminary integration testing.
It does not test actual Raft consensus or leader election.

## Client interface

The client provides automatic leader discovery, leader caching,
request retries and exponential backoff. Unique order and request
IDs are preserved during retries to prevent duplicate inventory
updates.

The command-line interface supports the following operations:

```sh
# Add stock
python -m gdis.cli --config config/cluster.local.json add X 10

# Purchase an item
python -m gdis.cli --config config/cluster.local.json buy X 1 --order-id order-001

# Cancel an order
python -m gdis.cli --config config/cluster.local.json cancel order-001

# Check stock
python -m gdis.cli --config config/cluster.local.json get X

# Read from a specific replica
python -m gdis.cli --config config/cluster.local.json get X --node r1

# Check cluster status
python -m gdis.cli --config config/cluster.local.json status

# Add a voting member
python -m gdis.cli --config config/cluster.local.json add-voter n4

# Remove a voting member
python -m gdis.cli --config config/cluster.local.json remove-voter n4
```

Membership changes work only on the Raft cluster, not with StubRaft. See
[Adding and removing a voter](#adding-and-removing-a-voter).

## Running on the VMs

TODO: describe how to deploy and start the nodes on the svm-11 VMs with `config/cluster.vms.json`.

## Experiments

### Load generator

The load generator supports concurrent BUY and GET requests,
configurable request rates, worker counts and read replica targets.
Results are exported as CSV and JSON files.

With an initial stock of 10 items and no previous purchases:

```sh
python -m tools.loadgen --config config/cluster.local.json --requests 50 --workers 50 --sku X --qty 1 --buy-ratio 1 --output results/smoke.csv
```

### Consistency verification

The verifier checks inventory conservation, non-negative stock,
replica state hashes, applied log consistency and the durability
of acknowledged purchases.

```sh
python -m tools.verify --config config/cluster.local.json --nodes n1 r1 r2 --log-root data/smoke --csv results/smoke.csv --sku X --expected-stock 0 --output results/smoke.verification.json
```

### Preliminary integration results

The local StubRaft integration test produced the following results:

- Concurrent purchase requests: 50
- Initial stock: 10
- Successful purchases: 10
- Rejected purchases (out of stock): 40
- Final stock: 0
- Mean request latency: 22.09 ms
- Identical state hashes across all three nodes
- Consistency verification: PASSED
- Automated tests: 215 passed

Test evidence is available in `docs/evidence/stub-smoke/`.
