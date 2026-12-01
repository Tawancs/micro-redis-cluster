#!/usr/bin/env bash
# Starts a static cluster in the background: 3 storage nodes that all follow
# the same ring (epoch 1), and 2 routers built from that same ring.
#
#   ./scripts/cluster.sh        # nodes 127.0.0.1:7001-7003, routers :6379 and :6380
#   ./scripts/stop.sh           # stops everything again
#
# Output goes to logs/node-<port>.log and logs/router-<port>.log, and PIDs to
# the matching .pid files, so `mrc-check --router-pid @logs/router-6379.pid` works.
#
# Override with NODE_PORTS="7001 7002", ROUTER_PORTS="6379", VNODES=64.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
HOST="127.0.0.1"
NODE_PORTS="${NODE_PORTS:-7001 7002 7003}"
ROUTER_PORTS="${ROUTER_PORTS:-6379 6380}"
VNODES="${VNODES:-128}"
EPOCH=1   # must match the router's static ring epoch
LOG_DIR="$ROOT/logs"
BIN_DIR="$ROOT/target/release"

# True if something accepts TCP connections on $HOST:$1.
port_open() {
    (exec 3<>"/dev/tcp/$HOST/$1") 2>/dev/null
}

# Sends one RESP command to $HOST:$1 and prints the first line of the reply.
# Plain bash, so the script doesn't need redis-cli.
resp() {
    local port=$1; shift
    exec 3<>"/dev/tcp/$HOST/$port"
    {
        printf '*%d\r\n' $#
        for arg in "$@"; do printf '$%d\r\n%s\r\n' ${#arg} "$arg"; done
    } >&3
    local reply=""
    IFS= read -r -t 5 reply <&3 || true
    exec 3<&-
    printf '%s\n' "${reply%$'\r'}"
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
for port in $NODE_PORTS $ROUTER_PORTS; do
    if port_open "$port"; then
        trap - ERR
        echo "cluster.sh: $HOST:$port is already in use (run ./scripts/stop.sh first?)" >&2
        exit 1
    fi
done

echo "Building release binaries..."
(cd "$ROOT" && cargo build --release --quiet -p storage -p router)
mkdir -p "$LOG_DIR"

NODES=()
for port in $NODE_PORTS; do NODES+=("$HOST:$port"); done

echo "Starting storage nodes:"
for port in $NODE_PORTS; do
    start node storage "$port" --host "$HOST" --port "$port"
done

# Every node gets the same ring. Until then a fresh node refuses every key.
echo "Installing ring epoch $EPOCH ($VNODES vnodes) on every node:"
for port in $NODE_PORTS; do
    reply=$(resp "$port" MRC.SETRING "$EPOCH" "$VNODES" "${NODES[@]}")
    if [ "$reply" != "+OK" ]; then
        echo "cluster.sh: MRC.SETRING on port $port replied: $reply" >&2
        false
    fi
    echo "  $HOST:$port OK"
done

# Routers are given the same nodes and vnodes, so they build the same ring.
NODE_FLAGS=()
for node in "${NODES[@]}"; do NODE_FLAGS+=(--node "$node"); done

echo "Starting routers:"
for port in $ROUTER_PORTS; do
    start router router "$port" --host "$HOST" --port "$port" --vnodes "$VNODES" \
        --pid-file "$LOG_DIR/router-$port.pid" "${NODE_FLAGS[@]}"
done

trap - ERR
echo
echo "Cluster is up. Try:  redis-cli -p ${ROUTER_PORTS%% *} PING"
echo "Stop it with:        ./scripts/stop.sh"
