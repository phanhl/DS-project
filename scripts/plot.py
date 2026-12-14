#!/usr/bin/env python3
"""Draws the figures from the CSV files of run_experiments.sh.

    python3 scripts/plot.py [results_dir]

PNG files go next to the CSV files; a missing experiment is skipped.
Needs pandas and matplotlib.
"""

import os
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402

DIR = "results"


def read(name):
    path = os.path.join(DIR, name)
    if os.path.exists(path):
        return pd.read_csv(path)
    print(f"  skip: {name} not found")
    return None


def figure(name, title, xlabel, ylabel, draw, size=(7, 4)):
    """One figure: draw(ax) plots the data, the rest is the same everywhere."""
    fig, ax = plt.subplots(figsize=size)
    draw(ax)
    ax.set(title=title, xlabel=xlabel, ylabel=ylabel)
    ax.grid(alpha=0.3)
    if ax.get_legend_handles_labels()[0]:
        ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(DIR, name), dpi=130)
    plt.close(fig)
    print(f"  {name}")


def plot_e1():
    df = read("e1_propagation.csv")
    if df is None:
        return

    def cdf(ax):  # fraction of (key, node) pairs reached after t ms
        for label, g in df.groupby("label", sort=False):
            ms = g["ms"].sort_values().reset_index(drop=True)
            ax.plot(ms, (ms.index + 1) / len(ms) * 100, label=label)
    figure("e1_propagation_cdf.png", "E1. When does a replica receive a write? (n = nodes, r = replicas)",
           "Time since the write (ms)", "Replica copies received (%)", cdf)

    last = df[df["rank"] == df.groupby("label")["rank"].transform("max")]  # the last node of each key
    g = last.groupby("label", sort=False)["ms"]

    def bars(ax):
        ax.bar(g.median().index, g.median(), label="median")
        ax.errorbar(g.median().index, g.median(), yerr=[g.median() - g.min(), g.quantile(0.95) - g.median()],
                    fmt="none", color="black", capsize=4, label="min .. p95")
    figure("e1_propagation_all.png", "E1. Time until all replicas receive a write", "", "ms", bars)


def plot_e2():
    df = read("e2_stale.csv")
    if df is not None:
        figure("e2_stale.png", "E2. Stale reads through the LB (g = gossip interval, ms)",
               "Delay between write and read (ms)", "Stale reads (%)",
               lambda ax: [ax.plot(g["delay_ms"], g["stale_pct"], marker="o", label=label)
                           for label, g in df.groupby("label", sort=False)])


def plot_e3():
    df = read("e3_recovery.csv")
    if df is None:
        return

    def draw(ax):
        for label, g in df.groupby("label", sort=False):
            if label.endswith("_r1"):
                ax.plot(g["t_ms"] / 1000, g["keys"], label=f"sync every {label[1:].split('_')[0]} ms")
    figure("e3_recovery.png", "E3. Slot recovery after a node restarts",
           "Time since restart (s)", "Keys on the restarted node", draw)


def plot_e4():
    df = read("e4_load.csv")
    if df is None:
        return
    for column, title, ylabel, name in [("ops_per_s", "E4. Throughput through the LB (50% reads)", "ops/s", "e4_throughput.png"),
                                        ("p99_ms", "E4. p99 latency through the LB", "ms", "e4_latency.png")]:
        figure(name, title, "Concurrent clients", ylabel,
               lambda ax, c=column: [ax.plot(g["clients"], g[c], marker="o", label=f"{label[1:]} nodes")
                                     for label, g in df.groupby("label", sort=False)])


def plot_e5():
    df = read("e5_conflict.csv")
    if df is not None:
        figure("e5_conflict.png", "E5. 5 nodes write the same 10,000 keys at once",
               "Run", "Time until replicas agree with their primaries (ms)", lambda ax: ax.bar(df["label"], df["converge_ms"]))


def main():
    global DIR
    DIR = sys.argv[1] if len(sys.argv) > 1 else "results"
    if not os.path.isdir(DIR):
        print(f"no directory {DIR}", file=sys.stderr)
        return 1
    for plot in (plot_e1, plot_e2, plot_e3, plot_e4, plot_e5):
        plot()
    return 0


if __name__ == "__main__":
    sys.exit(main())
