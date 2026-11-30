#!/usr/bin/env bash
# Starts a fresh, empty storage node in the background, prints its address as
# the last line of output, and exits. This is what `mrc-check --start-node` runs.
#
#   MRC_NODE_SEQ=1 ./scripts/start-node.sh    # -> 127.0.0.1:7101
#
# The node starts with an empty ring, so it refuses every key until the
# coordinator adds it with MRC.SETRING (cluster-ctl add-node).
#
# Its output goes to logs/node-<port>.log and its PID to logs/node-<port>.pid.
# Set MRC_STORAGE_BIN to use a different storage binary.
set -euo pipefail

if [ -z "${MRC_NODE_SEQ:-}" ]; then
    echo "start-node.sh: MRC_NODE_SEQ is not set (expected 1, 2, ...)" >&2
    exit 1
fi

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
HOST="127.0.0.1"
PORT=$((7100 + MRC_NODE_SEQ))
LOG_DIR="$ROOT/logs"
LOG="$LOG_DIR/node-$PORT.log"
PID_FILE="$LOG_DIR/node-$PORT.pid"
BIN="${MRC_STORAGE_BIN:-$ROOT/target/release/storage}"

# True if something accepts TCP connections on $HOST:$PORT.
port_open() {
    (exec 3<>"/dev/tcp/$HOST/$PORT") 2>/dev/null
}

# Make sure the binary matches the current code (a no-op when it's up to date),
# unless a binary was given. Cargo's output goes to stderr so stdout stays clean.
if [ -z "${MRC_STORAGE_BIN:-}" ]; then
    (cd "$ROOT" && cargo build --release --quiet -p storage) >&2
fi

# A node left over from an earlier run would make the new one fail to bind.
if port_open; then
    echo "start-node.sh: $HOST:$PORT is already in use (an old node still running?)" >&2
    exit 1
fi

mkdir -p "$LOG_DIR"

# nohup + redirecting stdout/stderr/stdin: the node must not keep our stdout
# open, or whoever reads it (mrc-check) would wait forever for it to close.
nohup "$BIN" --host "$HOST" --port "$PORT" >"$LOG" 2>&1 </dev/null &
PID=$!
echo "$PID" >"$PID_FILE"

# Wait up to 10 seconds for the node to accept connections.
for _ in $(seq 1 100); do
    if port_open; then
        echo "$HOST:$PORT"
        exit 0
    fi
    if ! kill -0 "$PID" 2>/dev/null; then
        echo "start-node.sh: storage exited early, last lines of $LOG:" >&2
        tail -n 20 "$LOG" >&2
        exit 1
    fi
    sleep 0.1
done

echo "start-node.sh: node on $HOST:$PORT did not start within 10s, see $LOG" >&2
kill "$PID" 2>/dev/null || true
exit 1
