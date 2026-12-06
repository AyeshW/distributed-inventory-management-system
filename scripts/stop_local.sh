#!/usr/bin/env bash
# Stop nodes started by run_local.sh: every running node, or only the ones named.
#
#   scripts/stop_local.sh           stop all
#   scripts/stop_local.sh n2        stop n2 only, for example to fail the leader by hand
set -euo pipefail
cd "$(dirname "$0")/.."

if [ $# -gt 0 ]; then
    nodes=("$@")
else
    nodes=()
    for pid_file in logs/*.pid; do
        [ -f "$pid_file" ] && nodes+=("$(basename "$pid_file" .pid)")
    done
fi

for node in "${nodes[@]}"; do
    pid_file="logs/$node.pid"
    if [ ! -f "$pid_file" ]; then
        echo "$node: no pid file"
        continue
    fi
    pid=$(cat "$pid_file")
    # Only signal the pid if it is still our node: pids are reused after a process exits.
    if ps -p "$pid" -o args= 2>/dev/null | grep -q "gdis.node --id $node "; then
        kill "$pid"
        for _ in $(seq 50); do
            ps -p "$pid" > /dev/null 2>&1 || break
            sleep 0.1
        done
        echo "stopped $node (pid $pid)"
    else
        echo "$node was not running"
    fi
    rm -f "$pid_file"
done
