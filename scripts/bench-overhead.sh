#!/usr/bin/env bash
# Experiment 4: what going through a router costs. Starts a one-node cluster
# (1 coordinator, 1 storage node, 1 router), so the node owns every key and
# redis-benchmark can talk to it directly too, then runs the same benchmark
# against the node and against the router, and stops the cluster.
#
#   ./scripts/bench-overhead.sh                       # writes experiments/results/overhead.csv
#   REQUESTS=200000 CLIENTS=100 ./scripts/bench-overhead.sh
#
# Needs redis-benchmark (it comes with Redis: `brew install redis`). The node
# and router ports are 7001 and 6379, so stop any running cluster first.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
HOST="127.0.0.1"
NODE_PORT=7001
ROUTER_PORT=6379
REQUESTS="${REQUESTS:-100000}"
CLIENTS="${CLIENTS:-50}"
TESTS="set,get,lpush,rpush"
OUT="${OUT:-$ROOT/experiments/results/overhead.csv}"

if ! command -v redis-benchmark >/dev/null; then
    echo "bench-overhead.sh: redis-benchmark not found (brew install redis)" >&2
    exit 1
fi

NODE_PORTS="$NODE_PORT" ROUTER_PORTS="$ROUTER_PORT" "$ROOT/scripts/cluster.sh" >/dev/null
trap '"$ROOT/scripts/stop.sh" >/dev/null' EXIT

# Same keyspace size for both, so neither gets an easier cache pattern.
bench() {
    redis-benchmark -h "$HOST" -p "$1" -t "$TESTS" -n "$REQUESTS" -c "$CLIENTS" -r 100000 --csv 2>/dev/null
}

echo "redis-benchmark -t $TESTS -n $REQUESTS -c $CLIENTS, direct to the node and through the router..."
direct=$(bench "$NODE_PORT")
routed=$(bench "$ROUTER_PORT")

mkdir -p "$(dirname "$OUT")"
# redis-benchmark's CSV: "test","rps","avg_latency_ms","min_latency_ms",
# "p50_latency_ms","p95_latency_ms","p99_latency_ms","max_latency_ms".
{
    echo "target,test,rps,avg_ms,p50_ms,p99_ms"
    for target in direct router; do
        if [ "$target" = direct ]; then data=$direct; else data=$routed; fi
        echo "$data" | tail -n +2 | tr -d '"' |
            awk -F, -v t="$target" '{ printf "%s,%s,%s,%s,%s,%s\n", t, $1, $2, $3, $5, $7 }'
    done
} >"$OUT"

awk -F, '{ printf "%-8s %-10s %12s %8s %8s %8s\n", $1, $2, $3, $4, $5, $6 }' "$OUT"
echo
echo "Wrote $OUT"
