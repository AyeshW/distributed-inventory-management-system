#!/usr/bin/env bash
# Start gdis nodes from config/cluster.local.json in the background.
#
#   scripts/run_local.sh            start voters n1, n2, n3 and read replicas r1, r2, r3
#   scripts/run_local.sh n4 r1      start other nodes from the same config
#   scripts/run_local.sh --clean    delete the named nodes' data and logs first (fresh cluster)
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
if [ ${#nodes[@]} -eq 0 ]; then
    nodes=(n1 n2 n3 r1 r2 r3)
fi

is_running() {
    [ -f "logs/$1.pid" ] && ps -p "$(cat "logs/$1.pid")" -o args= 2>/dev/null | grep -q "gdis.node --id $1 "
}

mkdir -p logs
for node in "${nodes[@]}"; do
    if is_running "$node"; then
        echo "$node is already running (pid $(cat "logs/$node.pid"))"
        continue
    fi
    if $clean; then
        data_dir=$("$PYTHON" -c "from gdis.config import load_config; print(load_config('$CONFIG').node('$node').data_dir)")
        rm -rf "$data_dir" "logs/$node.log" "logs/$node.out"
    fi
    nohup "$PYTHON" -m gdis.node --id "$node" --config "$CONFIG" >> "logs/$node.out" 2>&1 &
    echo $! > "logs/$node.pid"
    echo "started $node (pid $!), event log logs/$node.log"
done
