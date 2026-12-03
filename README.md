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

TODO: describe how to start a cluster on one machine with `config/cluster.local.json`.

## Running on the VMs

TODO: describe how to deploy and start the nodes on the svm-11 VMs with `config/cluster.vms.json`.

## Experiments

TODO: describe how to run the experiments and plot the results.
