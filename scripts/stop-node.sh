#!/usr/bin/env bash
# Stops one storage node that start-node.sh or cluster.sh started, using its
# PID file in logs/. This is what `mrc-check --stop-node` runs after a
# successful remove-node, so the removed node really goes away.
#
#   MRC_NODE_ADDR=127.0.0.1:7101 ./scripts/stop-node.sh
#   ./scripts/stop-node.sh 127.0.0.1:7101
#
# Only stop a node after its remove-node finished: from then on it owns no keys.
# A node that isn't running (or a PID that now belongs to another program) is
# not an error, so mrc-check never sees a failure for a node that's already gone.
set -euo pipefail

ADDR="${1:-${MRC_NODE_ADDR:-}}"
if [ -z "$ADDR" ]; then
    echo "stop-node.sh: give the node as HOST:PORT or set MRC_NODE_ADDR" >&2
    exit 1
fi

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PORT="${ADDR##*:}"
PID_FILE="$ROOT/logs/node-$PORT.pid"

if [ ! -f "$PID_FILE" ]; then
    echo "stop-node.sh: no PID file for $ADDR ($PID_FILE), nothing to stop" >&2
    exit 0
fi
PID=$(cat "$PID_FILE")

# Same check as stop.sh: never signal a PID that was reused by something else.
case "$(ps -p "$PID" -o comm= 2>/dev/null || true)" in
    *storage*) ;;
    *)
        echo "stop-node.sh: $ADDR is not running"
        rm -f "$PID_FILE"
        exit 0
        ;;
esac

kill -TERM "$PID" 2>/dev/null || true
for _ in $(seq 1 50); do
    kill -0 "$PID" 2>/dev/null || break
    sleep 0.1
done
if kill -0 "$PID" 2>/dev/null; then
    kill -KILL "$PID" 2>/dev/null || true
    echo "stop-node.sh: killed $ADDR (pid $PID)"
else
    echo "stop-node.sh: stopped $ADDR (pid $PID)"
fi
rm -f "$PID_FILE"
