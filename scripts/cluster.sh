#!/usr/bin/env bash
# Starts a cluster in the background: 3 storage nodes, the coordinator (which
# gives the nodes ring epoch 1), and 2 routers that get the ring from it.
#
#   ./scripts/cluster.sh        # coordinator :7000, nodes :7001-7003, routers :6379 and :6380
#   ./scripts/stop.sh           # stops everything again
#
# Output goes to logs/<name>-<port>.log, and PIDs to the matching .pid files,
# so `mrc-check --router-pid @logs/router-6379.pid` works.
#
# Override with NODE_PORTS="7001 7002", ROUTER_PORTS="6379", COORDINATOR_PORT=7000, VNODES=64.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
HOST="127.0.0.1"
NODE_PORTS="${NODE_PORTS:-7001 7002 7003}"
ROUTER_PORTS="${ROUTER_PORTS:-6379 6380}"
COORDINATOR_PORT="${COORDINATOR_PORT:-7000}"
VNODES="${VNODES:-128}"
LOG_DIR="$ROOT/logs"
BIN_DIR="$ROOT/target/release"

# True if something accepts TCP connections on $HOST:$1.
port_open() {
    (exec 3<>"/dev/tcp/$HOST/$1") 2>/dev/null
}

# Starts `$BIN_DIR/$2 <args>` in the background as logs/$1-$3.{log,pid} and
# waits up to 10 seconds for it to listen on port $3.
start() {
    local name=$1 bin=$2 port=$3; shift 3
    local log="$LOG_DIR/$name-$port.log"
    # nohup + redirects: the process must not hold our stdout open.
    nohup "$BIN_DIR/$bin" "$@" >"$log" 2>&1 </dev/null &
    local pid=$!
    echo "$pid" >"$LOG_DIR/$name-$port.pid"
    for _ in $(seq 1 100); do
        if port_open "$port"; then
            echo "  $name on $HOST:$port (pid $pid)"
            return 0
        fi
        if ! kill -0 "$pid" 2>/dev/null; then
            echo "cluster.sh: $name on port $port exited early, last lines of $log:" >&2
            tail -n 20 "$log" >&2
            return 1
        fi
        sleep 0.1
    done
    echo "cluster.sh: $name on port $port did not start within 10s, see $log" >&2
    return 1
}

# If anything below fails, don't leave half a cluster running.
trap 'echo "cluster.sh: failed, stopping what was started" >&2; "$ROOT/scripts/stop.sh" >&2' ERR

# Old processes would make the new ones fail to bind.
for port in $NODE_PORTS $COORDINATOR_PORT $ROUTER_PORTS; do
    if port_open "$port"; then
        trap - ERR
        echo "cluster.sh: $HOST:$port is already in use (run ./scripts/stop.sh first?)" >&2
        exit 1
    fi
done

echo "Building release binaries..."
(cd "$ROOT" && cargo build --release --quiet -p storage -p coordinator -p router)
mkdir -p "$LOG_DIR"

NODES=()
for port in $NODE_PORTS; do NODES+=("$HOST:$port"); done

echo "Starting storage nodes:"
for port in $NODE_PORTS; do
    start node storage "$port" --host "$HOST" --port "$port"
done

# The coordinator gives every node ring epoch 1 before it starts listening,
# so once its port is open the nodes are ready. Until then a fresh node
# refuses every key.
NODE_FLAGS=()
for node in "${NODES[@]}"; do NODE_FLAGS+=(--node "$node"); done

echo "Starting coordinator:"
start coordinator coordinator "$COORDINATOR_PORT" --host "$HOST" --port "$COORDINATOR_PORT" \
    --vnodes "$VNODES" "${NODE_FLAGS[@]}"

# Routers fetch the ring from the coordinator at startup, and again whenever
# a node tells them it has moved on (-MOVED).
echo "Starting routers:"
for port in $ROUTER_PORTS; do
    start router router "$port" --host "$HOST" --port "$port" \
        --coordinator "$HOST:$COORDINATOR_PORT" --pid-file "$LOG_DIR/router-$port.pid"
done

trap - ERR
echo
echo "Cluster is up. Try:  redis-cli -p ${ROUTER_PORTS%% *} PING"
echo "                     ./target/release/cluster-ctl --coordinator $HOST:$COORDINATOR_PORT status"
echo "Stop it with:        ./scripts/stop.sh"
