"""T10: two charts from docs/results/speed_test.json. Computes no new result.

Run after src/speed_test.py: docker compose run --rm --no-deps spark python src/speed_figures.py
"""
import argparse
import json
import statistics

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

from paper_figures import GRID, INK, SOFT  # noqa: E402

BLUE, ORANGE = "#257de0", "#f47230"


def tidy(ax, title, x, y):
    ax.set_title(title, color=INK, fontsize=12, loc="left")
    ax.set_xlabel(x, color=SOFT)
    ax.set_ylabel(y, color=SOFT)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0, colors=SOFT)
    ax.spines[:].set_visible(False)


def scaling(runs, path):
    """Every run is a dot. The dashed line is what perfect scaling from one thread would give."""
    threads = sorted({r["threads"] for r in runs})
    speed = {t: [r["flows_per_second"] for r in runs if r["threads"] == t] for t in threads}
    middle = [statistics.median(speed[t]) for t in threads]
    fig, ax = plt.subplots(figsize=(7.5, 4.8), layout="constrained")
    ax.plot(threads, [middle[0] * t / threads[0] for t in threads], color=SOFT, linewidth=1.2, linestyle="--",
            label="If every thread added as much as the first")
    ax.plot(threads, middle, color=BLUE, linewidth=2, label="Measured, middle of 3 runs")
    ax.plot([t for t in threads for _ in speed[t]], [v for t in threads for v in speed[t]], "o", color=BLUE, markersize=8, alpha=0.55,
            markeredgecolor="white", label="Single runs")
    for t, v in zip(threads, middle):
        ax.annotate(f"{v:,.0f}", (t, max(speed[t])), (0, 10), textcoords="offset points", ha="center", color=INK, fontsize=10)
    ax.axvline(4, color=SOFT, linewidth=0.8, linestyle=":")
    ax.text(4.08, 0.97, "4 real cores", transform=ax.get_xaxis_transform(), color=SOFT, fontsize=9, va="top")
    ax.set_xticks(threads)
    ax.set_ylim(0, max(max(max(v) for v in speed.values()) * 1.9, middle[0] * 2))
    ax.yaxis.set_major_formatter(lambda v, _: f"{v:,.0f}")
    tidy(ax, "Emptying a full Kafka topic: more threads, how much faster?", "Spark threads = topic partitions", "Flows scored per second")
    ax.legend(frameon=False, fontsize=9, loc="lower right")
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def delays(runs, path):
    rates = sorted({r["rate"] for r in runs})
    fig, ax = plt.subplots(figsize=(7.5, 4.8), layout="constrained")
    for key, colour, label in (("95th_percentile", ORANGE, "95 of 100 flows are faster"), ("median", BLUE, "Half of the flows are faster")):
        values = {r: [x["delay_seconds"][key] for x in runs if x["rate"] == r] for r in rates}
        ax.plot(rates, [statistics.median(values[r]) for r in rates], color=colour, linewidth=2, label=label)
        ax.plot([r for r in rates for _ in values[r]], [v for r in rates for v in values[r]], "o", color=colour, markersize=7, alpha=0.55,
                markeredgecolor="white")
    ax.axhline(5, color=SOFT, linewidth=1, linestyle="--")
    ax.text(rates[0], 5.3, "Limit of the rule: 5 s", color=SOFT, fontsize=9)
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xticks(rates, [f"{r:,}" for r in rates], fontsize=9)
    ax.minorticks_off()
    ax.yaxis.set_major_formatter(lambda v, _: f"{v:g}")
    ax.set_yticks([v for v in (0.2, 0.5, 1, 2, 5, 10, 20, 50, 100, 200) if v <= 2 * max(r["delay_seconds"]["95th_percentile"] for r in runs)])
    tidy(ax, "Delay from sending a flow to its prediction, 3 runs per rate", "Flows sent per second", "Seconds, logarithmic scale")
    ax.legend(frameon=False, fontsize=9, loc="lower left", bbox_to_anchor=(0, 0.56))
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--report", default="docs/results/speed_test.json")
    ap.add_argument("--out", default="docs/figures")
    args = ap.parse_args()
    with open(args.report, encoding="utf-8") as f:
        runs = json.load(f)["runs"]
    scaling([r for r in runs if r["step"] == "drain"], f"{args.out}/speed_threads.png")
    delays([r for r in runs if r["step"] == "sweep"], f"{args.out}/speed_delay.png")
    print(f"Saved two charts in {args.out}")


if __name__ == "__main__":
    main()
