#!/usr/bin/env bash
# Runs mrc-check against a fresh cluster, several times in a row. Each run
# starts a new cluster with cluster.sh (1 coordinator, 3 nodes, 2 routers),
# runs mrc-check with both routers and the last one paused by the default
# schedule (pause, add a node, resume, remove a node), and stops everything.
#
#   ./scripts/check.sh                  # one run
#   ./scripts/check.sh -n 10            # ten runs; races often show up only once in a while
#   ./scripts/check.sh -n 3 -- --strict --schedule 'sleep:3,stop,add,remove,sleep:3,cont,sleep:3'
#
# Arguments after `--` go to `mrc-check run` as they are. Every run gets a
# fresh cluster because mrc-check numbers its new nodes from 1 again
# (MRC_NODE_SEQ), so a second run against the same cluster would reuse the
# port of a node the first run added.
#
# Each run's output is kept as logs/checks/run-<n>.txt. Its history,
# logs/checks/run-<n>.jsonl, is kept only if the run failed, since one run's
# history is around 100 MB (set KEEP_HISTORIES=1 to keep them all). Re-check
# one with `mrc-check check logs/checks/run-3.jsonl`. Exits 0 only if every run
# passed.
#
# Uses MRC_CHECK=/path/to/mrc-check if set, else `mrc-check` from PATH, else
# builds ./mrc-check into target/release/mrc-check. NODE_PORTS,
# ROUTER_PORTS and COORDINATOR_PORT are passed on to cluster.sh.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
HOST="127.0.0.1"
NODE_PORTS="${NODE_PORTS:-7001 7002 7003}"
ROUTER_PORTS="${ROUTER_PORTS:-6379 6380}"
COORDINATOR_PORT="${COORDINATOR_PORT:-7000}"
export NODE_PORTS ROUTER_PORTS COORDINATOR_PORT
OUT_DIR="$ROOT/logs/checks"

RUNS=1
while [ $# -gt 0 ]; do
    case "$1" in
        -n) RUNS="$2"; shift 2 ;;
        --) shift; break ;;
        -h|--help) sed -n '2,24p' "$0"; exit 0 ;;
        *) echo "check.sh: unknown argument $1 (mrc-check flags go after --)" >&2; exit 1 ;;
    esac
done

# Use MRC_CHECK if set, else mrc-check from PATH, else build ./mrc-check
# into target/release (a no-op when it's up to date).
if [ -z "${MRC_CHECK:-}" ]; then
    MRC_CHECK="$(command -v mrc-check || true)"
fi
if [ -z "$MRC_CHECK" ] && [ -f "$ROOT/mrc-check/Cargo.toml" ]; then
    echo "Building mrc-check..."
    (cd "$ROOT" && cargo build --release --quiet --manifest-path mrc-check/Cargo.toml --target-dir target)
    MRC_CHECK="$ROOT/target/release/mrc-check"
fi
if [ -z "$MRC_CHECK" ] || [ ! -x "$MRC_CHECK" ]; then
    echo "check.sh: mrc-check not found; put it on PATH, set MRC_CHECK=/path/to/mrc-check, or put its source in ./mrc-check" >&2
    exit 1
fi

ROUTER_FLAGS=() NODE_FLAGS=()
for port in $ROUTER_PORTS; do ROUTER_FLAGS+=(--router "$HOST:$port"); done
for port in $NODE_PORTS; do NODE_FLAGS+=(--node "$HOST:$port"); done
# Pause the last router: clients on the others keep going meanwhile.
PAUSED_PORT="${ROUTER_PORTS##* }"

# Whatever happens (Ctrl-C included), leave nothing running.
trap '"$ROOT/scripts/stop.sh" >/dev/null' EXIT

mkdir -p "$OUT_DIR"
passed=0
failed_runs=()
for run in $(seq 1 "$RUNS"); do
    echo "=== run $run of $RUNS"
    "$ROOT/scripts/cluster.sh" >/dev/null
    status=0
    (cd "$ROOT" && "$MRC_CHECK" run "${ROUTER_FLAGS[@]}" "${NODE_FLAGS[@]}" \
        --start-node ./scripts/start-node.sh \
        --stop-node ./scripts/stop-node.sh \
        --ctl "./target/release/cluster-ctl --coordinator $HOST:$COORDINATOR_PORT" \
        --router-pid "@logs/router-$PAUSED_PORT.pid" \
        --history "$OUT_DIR/run-$run.jsonl" "$@") >"$OUT_DIR/run-$run.txt" 2>&1 || status=$?
    "$ROOT/scripts/stop.sh" >/dev/null

    # The summary lines: outcomes, latency, violations and the verdict.
    grep -E '^(outcomes|latency|safety|  [A-Z].* x[0-9]|PASS|FAIL)' "$OUT_DIR/run-$run.txt" || true
    if [ "$status" -eq 0 ]; then
        passed=$((passed + 1))
        [ -n "${KEEP_HISTORIES:-}" ] || rm -f "$OUT_DIR/run-$run.jsonl"
    else
        failed_runs+=("$run")
    fi
done

echo
echo "$passed of $RUNS runs passed. Outputs: logs/checks/run-<n>.txt"
if [ ${#failed_runs[@]} -gt 0 ]; then
    echo "Failed runs: ${failed_runs[*]}"
    exit 1
fi
