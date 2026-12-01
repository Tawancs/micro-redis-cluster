#!/usr/bin/env python3
"""Plots the experiment results for the README.

    python3 experiments/plot.py                  # reads and writes experiments/results/
    python3 experiments/plot.py --results DIR

Draws each plot whose CSV is there, and skips the rest:

- balance.csv (ring-stats)            -> balance.png
- movement.csv (ring-stats)           -> movement.png
- latency-timeline.csv and
  latency-summary.csv (migration-latency) -> latency.png
- overhead.csv (bench-overhead.sh)    -> overhead.png

Needs matplotlib (`pip3 install matplotlib`).
"""

import argparse
import csv
import re
from collections import defaultdict
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # files only, no window
import matplotlib.pyplot as plt  # noqa: E402


def read(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(line for line in f if not line.startswith("#")))


def balance(rows, out):
    by_nodes = defaultdict(list)
    for r in rows:
        by_nodes[int(r["nodes"])].append((int(r["vnodes"]), float(r["max_over_avg"])))
    fig, ax = plt.subplots(figsize=(6, 4))
    for nodes, points in sorted(by_nodes.items()):
        points.sort()
        ax.plot([v for v, _ in points], [m for _, m in points], marker="o", label=f"{nodes} nodes")
    ax.axhline(1.0, color="grey", linestyle="--", linewidth=1, label="perfect")
    ax.set_xscale("log")
    ax.set_xlabel("vnodes per node")
    ax.set_ylabel("busiest node / average")
    ax.set_title(f"Balance of {rows[0]['keys']} keys")
    ax.legend()
    fig.tight_layout()
    fig.savefig(out, dpi=150)


def movement(rows, out):
    # Adding a node only (removing it moves the same keys back).
    adds = [r for r in rows if int(r["nodes_after"]) > int(r["nodes_before"])]
    changes = sorted({(int(r["nodes_before"]), int(r["nodes_after"])) for r in adds})
    schemes = sorted({int(r["vnodes"]) for r in adds if r["scheme"] == "ring"})
    labels = [f"ring, {v} vnodes" for v in schemes] + ["hash mod N", "ideal"]
    fig, ax = plt.subplots(figsize=(9, 4))
    width = 0.8 / len(labels)
    for i, (before, after) in enumerate(changes):
        here = [r for r in adds if (int(r["nodes_before"]), int(r["nodes_after"])) == (before, after)]
        values = [float(next(r for r in here if r["scheme"] == "ring" and int(r["vnodes"]) == v)["moved_fraction"]) for v in schemes]
        values.append(float(next(r for r in here if r["scheme"] == "mod")["moved_fraction"]))
        values.append(float(here[0]["ideal_fraction"]))
        for j, value in enumerate(values):
            ax.bar(i + j * width, value, width, color=f"C{j}", label=labels[j] if i == 0 else None)
    ax.set_xticks([i + width * (len(labels) - 1) / 2 for i in range(len(changes))])
    ax.set_xticklabels([f"{b} -> {a} nodes" for b, a in changes])
    ax.set_ylabel("fraction of keys that change owner")
    ax.set_title("Keys moved when a node is added")
    ax.legend(fontsize=8, loc="upper left", bbox_to_anchor=(1, 1))
    fig.tight_layout()
    fig.savefig(out, dpi=150)


def latency(timeline, summary_path, out):
    title = "Latency during the change"
    with open(summary_path) as f:
        first = f.readline()
    window = None
    if first.startswith("#"):
        title = first[1:].strip().split(", change")[0]
        # "... change from 5000.1 ms to 5432.0 ms"
        found = re.search(r"from ([0-9.]+) ms to ([0-9.]+) ms", first)
        if found:
            window = (float(found[1]) / 1000, float(found[2]) / 1000)
    fig, ax = plt.subplots(figsize=(8, 4))
    for moved, color, label in [("0", "C0", "keys that stay"), ("1", "C3", "keys that move")]:
        rows = [r for r in timeline if r["moved"] == moved and r["ok"] == "1"]
        ax.scatter([float(r["start_ms"]) / 1000 for r in rows], [float(r["latency_ms"]) for r in rows], s=2, color=color, label=label, alpha=0.5)
    if window:
        ax.axvspan(*window, color="grey", alpha=0.2, label="change running")
    ax.set_yscale("log")
    ax.set_xlabel("time since the load started (s)")
    ax.set_ylabel("request latency (ms)")
    ax.set_title(title)
    ax.legend(markerscale=4)
    fig.tight_layout()
    fig.savefig(out, dpi=150)


def overhead(rows, out):
    tests = list(dict.fromkeys(r["test"] for r in rows))
    fig, ax = plt.subplots(figsize=(6, 4))
    for j, target in enumerate(["direct", "router"]):
        values = [float(next(r for r in rows if r["target"] == target and r["test"] == t)["rps"]) for t in tests]
        ax.bar([i + j * 0.4 for i in range(len(tests))], values, 0.4, label="direct to node" if target == "direct" else "through router")
    ax.set_xticks([i + 0.2 for i in range(len(tests))])
    ax.set_xticklabels(tests)
    ax.set_ylabel("requests per second")
    ax.set_title("Router overhead (redis-benchmark)")
    ax.legend()
    fig.tight_layout()
    fig.savefig(out, dpi=150)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--results", type=Path, default=Path(__file__).parent / "results")
    results = parser.parse_args().results

    plots = [
        ("balance.csv", "balance.png", lambda: balance(read(results / "balance.csv"), results / "balance.png")),
        ("movement.csv", "movement.png", lambda: movement(read(results / "movement.csv"), results / "movement.png")),
        ("latency-timeline.csv", "latency.png", lambda: latency(read(results / "latency-timeline.csv"), results / "latency-summary.csv", results / "latency.png")),
        ("overhead.csv", "overhead.png", lambda: overhead(read(results / "overhead.csv"), results / "overhead.png")),
    ]
    for csv_name, png_name, draw in plots:
        if (results / csv_name).exists():
            draw()
            print(f"wrote {results / png_name}")
        else:
            print(f"skipped {png_name}: no {csv_name}")


if __name__ == "__main__":
    main()
