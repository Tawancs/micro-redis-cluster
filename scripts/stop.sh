#!/usr/bin/env bash
# Stops every storage node, router and coordinator started by cluster.sh or
# start-node.sh, using the PID files in logs/. Safe to run when nothing is running.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LOG_DIR="$ROOT/logs"

shopt -s nullglob
pid_files=("$LOG_DIR"/*.pid)
if [ ${#pid_files[@]} -eq 0 ]; then
    echo "Nothing to stop."
    exit 0
fi

for pid_file in "${pid_files[@]}"; do
    name=$(basename "$pid_file" .pid)
    pid=$(cat "$pid_file")

    # Skip a PID that is gone, or that now belongs to some other program.
    command=$(ps -p "$pid" -o comm= 2>/dev/null || true)
    case "$command" in
        *storage*|*router*|*coordinator*) ;;
        *)
            echo "  $name: not running"
            rm -f "$pid_file"
            continue
            ;;
    esac

    # A router paused with SIGSTOP (as mrc-check does) can't act on SIGTERM
    # until it is resumed.
    kill -CONT "$pid" 2>/dev/null || true
    kill -TERM "$pid" 2>/dev/null || true
    for _ in $(seq 1 50); do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
        kill -KILL "$pid" 2>/dev/null || true
        echo "  $name: killed (pid $pid)"
    else
        echo "  $name: stopped (pid $pid)"
    fi
    rm -f "$pid_file"
done
