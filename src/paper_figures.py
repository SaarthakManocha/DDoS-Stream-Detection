"""T17: our versions of the paper's Fig. 4 and Fig. 5, and our results beside its Table 4.

Run after paper_models.py: docker compose run --rm spark python src/paper_figures.py
Writes docs/figures/*.png and docs/paper-comparison.md from docs/results/paper_models.json. Computes no new result.
"""
import argparse
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

NAMES = {"always_attack": "Always attack", "xgboost": "XGBoost", "random_forest": "Random Forest", "svm": "SVM",
         "k_means": "K-Means", "naive_bayes": "Naive Bayes", "logistic_regression": "Logistic Regression"}
TESTS = {"same_day": "Same day (01-12, last 30%)", "unseen_day": "Unseen day (train 01-12, test 03-11)"}
METRICS = {"accuracy": "Accuracy", "precision": "Precision", "recall": "Recall", "specificity": "Specificity",
           "f1": "F1 score", "balanced_accuracy": "Balanced accuracy"}
# Table 4 as printed: TP, FN, FP, TN, then accuracy, precision, recall, specificity and F1 in percent.
# The percentages do not follow from the counts (docs/paper-notes.md); nothing is corrected here.
PAPER = {"xgboost": (120, 10, 5, 135, 95.2, 89.0, 95.2, 96.0, 88.7),
         "random_forest": (118, 12, 6, 134, 93.2, 89.4, 91.2, 95.3, 87.1),
         "svm": (119, 11, 7, 133, 91.2, 91.0, 91.0, 95.0, 85.0),
         "k_means": (105, 25, 15, 125, 84.6, 88.0, 81.6, 89.4, 80.1),
         "naive_bayes": (95, 35, 20, 120, 76.9, 76.0, 73.1, 85.2, 67.9),
         "logistic_regression": (110, 20, 18, 122, 74.1, 75.0, 84.6, 87.1, 70.4)}
PAPER_LABEL = "Reported by the paper, other data sample, not directly comparable"
INK, SOFT, GRID = "#191919", "#666666", "#e4e4e4"
COLOURS = {"same_day": "#257de0", "unseen_day": "#f47230"}
BLUES = LinearSegmentedColormap.from_list("blues", ["#f2f7fd", "#257de0", "#0c3a70"])


def confusion_figure(results, title, path):
    """Coloured by share of the actual class: by count, the few benign flows would all look empty."""
    fig, axes = plt.subplots(2, 3, figsize=(11, 7.4), layout="constrained")
    for ax, name in zip(axes.flat, PAPER):
        r = results[name]
        counts = [[r["tp"], r["fn"]], [r["fp"], r["tn"]]]
        shares = [[n / sum(row) for n in row] for row in counts]
        image = ax.imshow(shares, cmap=BLUES, vmin=0, vmax=1)
        for y in range(2):
            for x in range(2):
                ax.text(x, y, f"{counts[y][x]:,}\n{shares[y][x]:.2%}", ha="center", va="center", fontsize=12,
                        color="white" if shares[y][x] > 0.45 else INK)
        ax.set_title(NAMES[name], color=INK, fontsize=12)
        ax.set_xticks([0, 1], ["Attack", "Benign"])
        ax.set_yticks([0, 1], ["Attack", "Benign"], rotation=90, va="center")
        ax.set_xlabel("Predicted", color=SOFT)
        ax.set_ylabel("Actual", color=SOFT)
        ax.tick_params(length=0, colors=SOFT)
        ax.spines[:].set_visible(False)
    bar = fig.colorbar(image, ax=axes, shrink=0.6, format=lambda v, _: f"{v:.0%}")
    bar.set_label("Share of the actual class", color=SOFT)
    bar.outline.set_visible(False)
    fig.suptitle(f"Confusion matrices, 20 features of the paper\n{title}", color=INK, fontsize=13)
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def metrics_figure(runs, path):
    fig, axes = plt.subplots(2, 3, figsize=(17, 9), layout="constrained")
    order = [*PAPER, "always_attack"]
    for ax, (metric, title) in zip(axes.flat, METRICS.items()):
        for i, (test, label) in enumerate(TESTS.items()):
            values = [100 * (runs[test]["results"][m][metric] or 0) for m in order]
            bars = ax.bar([x + (i - 0.5) * 0.42 for x in range(len(order))], values, 0.38, color=COLOURS[test],
                          label=label)
            ax.bar_label(bars, [f"{v:.1f}" for v in values], fontsize=6.8, color=INK, padding=2)
        ax.set_title(f"{title} (%)", color=INK, fontsize=12)
        ax.set_ylim(0, 108)
        ax.set_yticks(range(0, 101, 20))
        ax.set_xticks(range(len(order)), [NAMES[m].replace(" ", "\n") for m in order], fontsize=9)
        ax.axvline(len(order) - 1.5, color=SOFT, linewidth=0.8, linestyle=":")
        ax.grid(axis="y", color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        ax.tick_params(length=0, colors=SOFT)
        ax.spines[:].set_visible(False)
    handles, labels = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="outside lower center", ncols=2, frameon=False, fontsize=11)
    fig.suptitle("Six models on the paper's 20 features. \"Always attack\" is no model: most test flows are attacks",
                 color=INK, fontsize=14)
    fig.savefig(path, dpi=200, facecolor="white")
    plt.close(fig)


def table(head, rows):
    return "\n".join(["| " + " | ".join(head) + " |", "|" + "---|" * len(head),
                      *["| " + " | ".join(map(str, r)) + " |" for r in rows]])


def percent(v):
    return "none" if v is None else f"{100 * v:.2f}"


def our_table(results):
    head = ["Model", "TP", "FN", "FP", "TN", "Accuracy", "Balanced accuracy", "Precision", "Recall", "Specificity",
            "F1", "False positive rate", "False negative rate"]
    keys = ("accuracy", "balanced_accuracy", "precision", "recall", "specificity", "f1", "false_positive_rate",
            "false_negative_rate")
    return table(head, [[NAMES[m], *[f"{r[k]:,}" for k in ("tp", "fn", "fp", "tn")], *[percent(r[k]) for k in keys]]
                        for m, r in results.items()])


def attack_table(results):
    types = list(results["xgboost"]["recall_by_attack"])
    return table(["Attack type", *[NAMES[m] for m in PAPER]],
                 [[t, *[percent(results[m]["recall_by_attack"][t]) for m in PAPER]] for t in types])


def document(report):
    runs = report["runs"]
    parts = [f"""# The paper's experiment on our data (T17)

Written by `python src/paper_figures.py` from docs/results/paper_models.json. Do not edit by hand.
Run: `{report["command"]}`, {report["date"]}, seed {report["seed"]}. All values in percent except the counts. Attack is the positive class.
Attacks were downsampled, so accuracy, precision and F1 depend on the sample. Compare accuracy with "Always attack".

## {PAPER_LABEL}

Table 4 as printed. Its percentages do not follow from its own counts (docs/paper-notes.md).

""" + table(["Model", "TP", "FN", "FP", "TN", "Accuracy", "Precision", "Recall", "Specificity", "F1"],
            [[NAMES[m], *v] for m, v in PAPER.items()])]
    for suffix, setup in (("", "with Destination Port (the paper's setup)"), ("_no_port", "without Destination Port")):
        for test, title in TESTS.items():
            r = runs[test + suffix]
            parts.append(f"## {title}, {setup}\n\nTrained on {r['train_attack']:,} attack and {r['train_benign']:,} "
                         f"benign flows, {len(r['features'])} features.\n\n{our_table(r['results'])}\n\n"
                         f"Recall by attack type:\n\n{attack_table(r['results'])}")
    clusters = [[run, c, f"{i['benign_rows']:,}", f"{i['attack_rows']:,}", percent(i["weighted_attack_share"]), i["name"]]
                for run, r in runs.items() for c, i in r["results"]["k_means"]["clusters_in_training"].items()]
    parts.append("## The two K-Means clusters in the training rows\n\nEach is named after the class with the larger "
                 "class-weighted share.\n\n" + table(["Run", "Cluster", "Benign rows", "Attack rows",
                                                      "Weighted attack share", "Name"], clusters))
    return "\n\n".join(parts) + "\n"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--report", default="docs/results/paper_models.json")
    ap.add_argument("--figures", default="docs/figures")
    ap.add_argument("--document", default="docs/paper-comparison.md")
    args = ap.parse_args()
    with open(args.report) as f:
        report = json.load(f)
    os.makedirs(args.figures, exist_ok=True)
    for test, title in TESTS.items():
        confusion_figure(report["runs"][test]["results"], title,
                         os.path.join(args.figures, f"fig4_confusion_{test}.png"))
    metrics_figure(report["runs"], os.path.join(args.figures, "fig5_metrics.png"))
    with open(args.document, "w", encoding="utf-8", newline="\n") as f:
        f.write(document(report))
    print(f"Saved three figures in {args.figures} and {args.document}")


if __name__ == "__main__":
    main()
