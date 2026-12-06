#!/usr/bin/env bash
# Start gdis nodes from config/cluster.local.json in the background.
#
#   scripts/run_local.sh            start voters n1, n2, n3 and read replicas r1, r2, r3
#   scripts/run_local.sh n4 r1      start other nodes from the same config
#   scripts/run_local.sh --clean    fresh cluster: delete the data and logs of every node in the
#                                   config that is not running (spares too), then start the defaults
#   scripts/run_local.sh --clean n4 delete n4's data and logs, then start it
#
# Event log: logs/<node_id>.log, one JSON object per line.
# Python output and tracebacks: logs/<node_id>.out. Process id: logs/<node_id>.pid.
set -euo pipefail
cd "$(dirname "$0")/.."

CONFIG=config/cluster.local.json
PYTHON=${PYTHON:-python3}

clean=false
nodes=()
for arg in "$@"; do
    case "$arg" in
        --clean) clean=true ;;
        *) nodes+=("$arg") ;;
    esac
done
fresh_cluster=false
if [ ${#nodes[@]} -eq 0 ]; then
    nodes=(n1 n2 n3 r1 r2 r3)
    fresh_cluster=$clean
fi

is_running() {
    [ -f "logs/$1.pid" ] && ps -p "$(cat "logs/$1.pid")" -o args= 2>/dev/null | grep -q "gdis.node --id $1 "
}

clean_node() {
    local data_dir
    data_dir=$("$PYTHON" -c "from gdis.config import load_config; print(load_config('$CONFIG').node('$1').data_dir)")
    rm -rf "$data_dir" "logs/$1.log" "logs/$1.out"
}

mkdir -p logs
if $clean; then
    if $fresh_cluster; then
        # A log left from an earlier cluster would make that node follow a voter list that no
        # longer exists, so a fresh cluster starts without any old data.
        to_clean=$("$PYTHON" -c "from gdis.config import load_config; print(' '.join(n.node_id for n in load_config('$CONFIG').nodes))")
    else
        to_clean="${nodes[*]}"
    fi
    for node in $to_clean; do
        if is_running "$node"; then
            echo "$node is running, its data is kept"
        else
            clean_node "$node"
        fi
    done
fi

for node in "${nodes[@]}"; do
    if is_running "$node"; then
        echo "$node is already running (pid $(cat "logs/$node.pid"))"
        continue
    fi
    nohup "$PYTHON" -m gdis.node --id "$node" --config "$CONFIG" >> "logs/$node.out" 2>&1 &
    echo $! > "logs/$node.pid"
    echo "started $node (pid $!), event log logs/$node.log"
done
