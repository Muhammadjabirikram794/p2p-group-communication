"""
plot_results.py - Turn results/*.csv (from the bench_* tools) into report graphs.

    pip install matplotlib
    python tools/plot_results.py          # -> results/*.png
"""

import csv
import os
import statistics
from collections import defaultdict

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt   # noqa: E402

R = "results"
BLUE, ORANGE, GREEN, GREY = "#2a6fdb", "#e8833a", "#3aa35b", "#888888"


def read(name):
    path = os.path.join(R, name)
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return list(csv.DictReader(f))


def grouped(rows, key, val):
    g = defaultdict(list)
    for r in rows:
        if r[val] != "":
            g[float(r[key])].append(float(r[val]))
    xs = sorted(g)
    return xs, [statistics.mean(g[x]) for x in xs]


def save(fig, name):
    fig.tight_layout()
    fig.savefig(os.path.join(R, name), dpi=150)
    plt.close(fig)
    print("wrote", os.path.join(R, name))


def style(ax, title, xlabel, ylabel):
    ax.set_title(title, fontsize=11, loc="left")
    ax.set_xlabel(xlabel)
    ax.set_ylabel(ylabel)
    ax.grid(alpha=0.3)
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)


def plot_loss():
    rows = read("loss.csv")
    if not rows:
        return
    xs, ys = grouped(rows, "loss", "mbps")
    _, rx = grouped(rows, "loss", "retransmits")
    fig, ax = plt.subplots(figsize=(6, 3.6))
    ax.plot([x * 100 for x in xs], ys, "o-", color=BLUE, label="throughput")
    style(ax, "Throughput vs. packet loss (2 MB transfer)", "packet loss (%)", "MB/s")
    ax2 = ax.twinx()
    ax2.bar([x * 100 for x in xs], rx, width=1.2, alpha=0.25, color=ORANGE,
            label="timeout retransmissions")
    ax2.set_ylabel("retransmissions")
    fig.legend(loc="upper right", bbox_to_anchor=(0.88, 0.85), fontsize=8)
    save(fig, "loss.png")


def plot_window():
    rows = read("window.csv")
    if not rows:
        return
    xs, ys = grouped(rows, "window", "mbps")
    fig, ax = plt.subplots(figsize=(6, 3.6))
    ax.plot(xs, ys, "o-", color=BLUE)
    ax.set_xscale("log", base=2)
    ax.set_xticks(xs, [str(int(x)) for x in xs])
    style(ax, "Throughput vs. send window (5 % loss)", "window (segments)", "MB/s")
    save(fig, "window.png")


def plot_chat():
    rows = read("chat_latency.csv")
    if not rows:
        return
    g = defaultdict(list)
    for r in rows:
        g[r["scenario"]].append(float(r["latency_ms"]))
    names = [n for n in ("idle", "separate", "same_stream") if n in g]
    labels = {"idle": "no transfer", "separate": "transfer, chat on own stream",
              "same_stream": "transfer, chat on file stream"}
    meds = [statistics.median(g[n]) for n in names]
    fig, ax = plt.subplots(figsize=(6, 3.6))
    bars = ax.bar([labels[n] for n in names], meds, color=[GREY, GREEN, ORANGE])
    ax.set_yscale("log")
    for b, v in zip(bars, meds):
        ax.text(b.get_x() + b.get_width() / 2, v * 1.15, "%.1f ms" % v,
                ha="center", fontsize=9)
    style(ax, "Median chat latency during a 4 MB file transfer", "", "latency (ms, log)")
    ax.tick_params(axis="x", labelsize=8)
    save(fig, "chat_latency.png")


def plot_sources():
    rows = read("sources.csv")
    if not rows:
        return
    xs, ys = grouped(rows, "max_sources", "mbps")
    fig, ax = plt.subplots(figsize=(6, 3.6))
    ax.plot(xs, ys, "o-", color=BLUE, label="measured")
    ax.plot(xs, [ys[0] * x for x in xs], "--", color=GREY, label="ideal (linear)")
    ax.set_xticks(xs)
    style(ax, "Download throughput vs. number of sources (1 MB/s uplinks)",
          "parallel sources", "MB/s")
    ax.legend(fontsize=8)
    save(fig, "sources.png")


def plot_chunksize():
    rows = read("chunksize.csv")
    if not rows:
        return
    xs, ys = grouped(rows, "chunk_kb", "seconds")
    fig, ax = plt.subplots(figsize=(6, 3.6))
    ax.plot(xs, ys, "o-", color=BLUE)
    ax.set_xscale("log", base=2)
    ax.set_xticks(xs, [str(int(x)) for x in xs])
    style(ax, "Download time vs. chunk size (4 MB file, 4 peers)", "chunk size (KB)",
          "seconds")
    save(fig, "chunksize.png")


def plot_replication():
    rows = read("replication.csv")
    if not rows:
        return
    rs = [int(r["r"]) for r in rows]
    fig, ax = plt.subplots(figsize=(6, 3.6))
    ax.bar([r - 0.2 for r in rs], [float(r["overhead"]) for r in rows], width=0.4,
           color=BLUE, label="storage used (x file size)")
    ax2 = ax.twinx()
    ax2.plot(rs, [100 * float(r["survive_1_failure"]) for r in rows], "o-",
             color=GREEN, label="file survives 1 crash (%)")
    ax2.plot(rs, [100 * float(r["survive_2_failures"]) for r in rows], "s--",
             color=ORANGE, label="file survives 2 crashes (%)")
    ax2.set_ylim(-5, 105)
    ax.set_xticks(rs)
    style(ax, "Replication level vs. storage and fault tolerance", "replication R",
          "storage (x)")
    ax2.set_ylabel("survival (%)")
    fig.legend(loc="upper left", bbox_to_anchor=(0.1, 0.88), fontsize=8)
    save(fig, "replication.png")


def plot_failover():
    rows = read("failover.csv")
    if not rows:
        return
    g = defaultdict(list)
    for r in rows:
        g[r["scenario"]].append(float(r["seconds"]))
    names = [n for n in ("baseline", "crash") if n in g]
    fig, ax = plt.subplots(figsize=(6, 3.6))
    ax.bar(["no failure", "source crashes mid-download"],
           [statistics.mean(g[n]) for n in names], color=[BLUE, ORANGE][:len(names)])
    det = [float(r["detect_seconds"]) for r in rows if r.get("detect_seconds")]
    sub = " (mean detection %.1f s)" % statistics.mean(det) if det else ""
    style(ax, "Download time with a crashed source" + sub, "", "seconds")
    save(fig, "failover.png")


if __name__ == "__main__":
    os.makedirs(R, exist_ok=True)
    for fn in (plot_loss, plot_window, plot_chat, plot_sources, plot_chunksize,
               plot_replication, plot_failover):
        fn()
