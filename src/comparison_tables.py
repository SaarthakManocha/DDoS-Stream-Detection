"""T20, step 4: all tables of "with and without Kafka and Spark" in docs/with-without.md.

Run: python src/comparison_tables.py     (standard library only)
"""
import argparse
import json
import statistics

NAMES = {"xgboost": "XGBoost", "random_forest": "Random Forest", "svm": "SVM (linear)", "k_means": "K-Means",
         "naive_bayes": "Naive Bayes", "logistic_regression": "Logistic Regression",
         "xgboost_1_thread": "XGBoost, 1 thread (T17's setting)"}
# Section VI-A of the paper, accuracy in percent without and with Kafka and Spark. It gives no pair for the other two.
PAPER = {"xgboost": (92, 95), "random_forest": (89, 94), "svm": (92, 93), "k_means": (78, 85)}


def table(head, rows):
    return "\n".join(["| " + " | ".join(head) + " |", "|" + "---|" * len(head),
                      *["| " + " | ".join(str(c) for c in row) + " |" for row in rows], ""])


def percent(x):
    return f"{100 * x:.2f}"


def counts(r):
    """Two reports, two spellings: false alarms / missed attacks."""
    return f"{r.get('false_alarms', r.get('fp')):,} / {r.get('missed_attacks', r.get('fn')):,}"


def one_or_range(values):
    """'5' if all runs agree, else '5 to 7'."""
    low, high = min(values), max(values)
    return f"{low:,}" if low == high else f"{low:,} to {high:,}"


def runs_of(times, side, model, share):
    return sorted((r for r in times["runs"] if (r["side"], r["model"], r["share"]) == (side, model, share)),
                  key=lambda r: r["round"])


def seconds(runs, key="training_seconds"):
    if not runs:
        return "stopped"
    return f"{statistics.median(r[key] for r in runs):.2f} ({', '.join(f'{r[key]:.2f}' for r in runs)})"


def times_faster(with_spark, without):
    """How many times faster the version without Spark is; below 1 Spark is faster."""
    if not with_spark or not without:
        return "-"
    return f"{statistics.median(r['training_seconds'] for r in with_spark) / statistics.median(r['training_seconds'] for r in without):.1f}"


def build(times, stream, starts=None):
    shares = sorted({r["share"] for r in times["runs"] if r["share"] != "warm-up"})
    top = shares[-1]
    models = [m for m in NAMES if m in stream["models"]]
    out = ["# With and without Kafka and Spark (T20)\n",
           "Written by `python src/comparison_tables.py`. Do not edit by hand. Reports: results/stream_vs_batch.json, "
           "results/training_times.json.\nTrained on 01-12, tested on 03-11, the paper's 20 features. Values in percent unless stated.\n",
           f"## The same {stream['flows']:,} flows, three ways\n",
           f"{stream['attacks']:,} attack and {stream['benign']:,} benign flows of 03-11 (seed 42). Errors are false alarms / missed attacks. "
           "\"Without\" is scikit-learn or XGBoost alone, trained on the same rows.\n"]
    always = stream["always_attack"]
    shown = [percent(always["accuracy"]), counts(always)]
    rows = [["Always attack", shown[0], percent(always["balanced_accuracy"]), shown[1], *shown, *shown, "",
             percent(always["balanced_accuracy"])]]
    for m in models:
        s, plain = stream["models"][m], runs_of(times, "plain", m, top)
        p = plain[0]["stream_sample"] if plain else None
        rows.append([NAMES[m], *([percent(p["accuracy"]), percent(p["balanced_accuracy"]), counts(p)] if p else ["stopped"] * 3),
                     *[x for side in ("batch", "stream") for x in (percent(s[side]["accuracy"]), counts(s[side]))],
                     f"{s['different_predictions']:,}", percent(s["stream"]["balanced_accuracy"])])
    out.append(table(["Model", "Without: accuracy", "balanced", "errors", "Spark batch: accuracy", "errors", "Kafka + Spark: accuracy", "errors",
                      "Predictions that differ, batch against stream", "Kafka + Spark: balanced"], rows))
    out += ["## Delay through Kafka and Spark, in seconds\n",
            f"From sending a flow to having its prediction, at {stream['flows_per_second']:.0f} flows a second, one run per model.\n",
            table(["Model", "Median", "95th percentile", "Largest"],
                  [[NAMES[m], *[f"{stream['models'][m]['delay_seconds'][k]:.2f}" for k in ("median", "95th_percentile", "largest")]]
                   for m in models]),
            "## Reported by the paper, not directly comparable\n",
            "Accuracy as its section VI-A gives it. The paper does not describe how the two sides were compared. Ours: the table above.\n",
            table(["Model", "Paper: without", "Paper: with", "Difference", "Ours: without", "Ours: with"],
                  [[NAMES[m], *(("not given", "not given", "-") if m not in PAPER else (*PAPER[m], f"+{PAPER[m][1] - PAPER[m][0]}")),
                    percent(plain[0]["stream_sample"]["accuracy"]) if (plain := runs_of(times, "plain", m, top)) else "stopped",
                    percent(stream["models"][m]["stream"]["accuracy"])] for m in models]),
            "## Training time in seconds\n",
            "Median of the runs, then every run in brackets. Reading and warm-up are not included. "
            "\"Times faster\" is Spark's median divided by the other: above 1 the version without Spark is faster.\n"]
    for share in shares:
        n = next(r["rows"] for r in times["runs"] if r["share"] == share)
        body = []
        for m in [*models, "xgboost_1_thread"]:
            a, b = runs_of(times, "spark", m, share), runs_of(times, "plain", m.replace("_1_thread", ""), share)
            same = m.endswith("_1_thread")
            body.append([NAMES[m], seconds(a), "(as above)" if same else seconds(b), "-" if same else times_faster(a, b)])
        out += [f"### {share}% of the training rows ({n:,})\n", table(["Model", "Spark", "Without Spark", "Times faster without"], body)]
    if times["stopped"]:
        out.append(f"Stopped after {times['limit_minutes']} minutes: " + ", ".join(f"{NAMES[m]} ({side}, {s}%)" for side, m, s in times["stopped"]) + "\n")

    def reading(side, share):
        """One reading per round for Spark, one per process for the other side; XGBoost's own Spark session is left out."""
        values = {(r["round"], r["reading_seconds"]) for r in times["runs"]
                  if r["side"] == side and r["share"] == share and not (side == "spark" and r["model"] == "xgboost")}
        v = sorted(x for _, x in values)
        return f"{statistics.median(v):.2f} ({v[0]:.2f} to {v[-1]:.2f}, {len(v)} readings)"

    out += ["### Reading time in seconds\n", "From Parquet files to rows ready for training.\n",
            table(["Training rows", "Spark", "Without Spark"], [[f"{s}%", reading("spark", s), reading("plain", s)] for s in shares]),
            "### Spark's warm-up fits, not counted above\n",
            "The first fit of each model in a session, on 10% of the rows, one per round.\n",
            table(["Model", "Seconds"], [[NAMES[m], ", ".join(f"{r['training_seconds']:.2f}" for r in runs_of(times, "spark", m, "warm-up"))]
                                         for m in [*models, "xgboost_1_thread"]]),
            "## Errors on all of 03-11, by share of training rows\n",
            "False alarms (of 56,965) / missed attacks (of 600,909). A range means that the runs differ although the seed is the same.\n"]
    for side, title in (("spark", "Spark"), ("plain", "Without Spark")):
        body = []
        for m in ([*models, "xgboost_1_thread"] if side == "spark" else models):
            row = [NAMES[m]]
            for s in shares:
                rs = [r["unseen_day"] for r in runs_of(times, side, m, s)]
                row += [one_or_range([r["fp"] for r in rs]) + " / " + one_or_range([r["fn"] for r in rs]),
                        percent(rs[0]["accuracy"]), percent(rs[0]["balanced_accuracy"])] if rs else ["stopped", "", ""]
            body.append(row)
        out += [f"### {title}\n", table(["Model", *[h for s in shares for h in (f"{s}%: errors", "accuracy", "balanced")]], body)]
    if starts:
        groups = {}
        for r in starts["runs"]:
            key = (r["cost"], r["false_alarms"])
            groups.setdefault(key, {"spark": [], "plain": [], "missed": [], "row": r})[r["side"]].append(r["seed"])
            groups[key]["missed"].append(r["missed_attacks"])
        out += ["## K-Means depends on its random start (diagnosis made after the scores were seen)\n",
                "All training rows, ten seeds on each side, all of 03-11. Cost is what K-Means tries to make small.\n",
                table(["Cost", "False alarms / missed attacks", "Accuracy", "Balanced", "Seeds with Spark", "Seeds without Spark"],
                      [[f"{cost:,}", f"{g['row']['false_alarms']:,} / {one_or_range(g['missed'])}", percent(g["row"]["accuracy"]),
                        percent(g["row"]["balanced_accuracy"]), *[", ".join(map(str, g[s])) or "none" for s in ("spark", "plain")]]
                       for (cost, _), g in sorted(groups.items())])]
    out += ["## Steps and warnings\n",
            table(["Model", "Share", "Spark: steps", "Without: steps", "Warnings without Spark"],
                  [[NAMES[m], f"{s}%", *[one_or_range([r["iterations"] for r in rs]) if (rs := runs_of(times, side, m, s)) else "stopped"
                                         for side in ("spark", "plain")],
                    "; ".join(sorted({w for r in runs_of(times, "plain", m, s) for w in r.get("warnings", [])})) or "none"]
                   for m in ("svm", "k_means", "logistic_regression") if m in models for s in shares]),
            "## Known differences between the two sides\n", *[f"- **{NAMES[m]}:** {t}" for m, t in times["differences"].items()], ""]
    return "\n".join(out)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--times", default="docs/results/training_times.json")
    ap.add_argument("--stream", default="docs/results/stream_vs_batch.json")
    ap.add_argument("--starts", default="docs/results/k_means_starts.json")
    ap.add_argument("--out", default="docs/with-without.md")
    args = ap.parse_args()
    reports = []
    for path in (args.times, args.stream, args.starts):
        with open(path, encoding="utf-8") as f:
            reports.append(json.load(f))
    text = build(*reports)
    with open(args.out, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    print(f"Saved {args.out}")


if __name__ == "__main__":
    main()
