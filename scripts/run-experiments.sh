#!/usr/bin/env bash
# Runs every experiment for the README and writes the results, CSVs and
# plots, to experiments/results/:
#
#   1+2. ring-stats: balance and key movement (offline, no cluster)
#   3.   migration-latency: latency of moved and unmoved keys during add-node
#   4.   bench-overhead.sh: redis-benchmark direct to a node vs through a router
#   then plot.py draws the plots.
#
#   ./scripts/run-experiments.sh
#
# Experiment 4 is skipped without redis-benchmark (brew install redis), and the
# plots without matplotlib (pip3 install matplotlib). Stop any running cluster
# first: this starts its own. COORDINATOR_PORT is honored, as in cluster.sh.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
HOST="127.0.0.1"
export COORDINATOR_PORT="${COORDINATOR_PORT:-7000}"
RESULTS="$ROOT/experiments/results"
BIN="$ROOT/target/release"

echo "Building the experiments..."
(cd "$ROOT" && cargo build --release --quiet -p experiments)
mkdir -p "$RESULTS"

echo
echo "=== 1+2. Ring balance and key movement"
"$BIN/ring-stats" --out "$RESULTS"

echo
echo "=== 3. Latency during add-node"
"$ROOT/scripts/cluster.sh" >/dev/null
trap '"$ROOT/scripts/stop.sh" >/dev/null' EXIT
node=$(MRC_NODE_SEQ=1 "$ROOT/scripts/start-node.sh" | tail -n 1)
"$BIN/migration-latency" --coordinator "$HOST:$COORDINATOR_PORT" --change add --node "$node" --out "$RESULTS"
"$ROOT/scripts/stop.sh" >/dev/null

echo
echo "=== 4. Router overhead"
if command -v redis-benchmark >/dev/null; then
    "$ROOT/scripts/bench-overhead.sh"
else
    echo "skipped: redis-benchmark not found (brew install redis)"
fi

echo
echo "=== Plots"
if python3 -c 'import matplotlib' 2>/dev/null; then
    python3 "$ROOT/experiments/plot.py" --results "$RESULTS"
else
    echo "skipped: matplotlib not found (pip3 install matplotlib)"
fi
