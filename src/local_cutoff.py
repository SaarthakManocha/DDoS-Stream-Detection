"""T26: keep every trained model of T23 and set only its cut-off again, on normal traffic of the network being watched.

Run, in this order, Kafka stopped (docker compose run --rm --no-deps spark python src/local_cutoff.py ...):
     winner    scores of the T23 winner, 5 seeds, for every flow of 03-11 and of the other network's 20-02
     paper     scores of the paper's five models with a score (K-Means has none), loaded as T23 saved them, 5 seeds
     evaluate  old and new cut-off for all six, on both days, and the figure. Reads the saved scores, trains nothing
     figure    the figure alone, from the report
     ranking   added with T18: how well the scores rank attack above normal flows, whatever the cut-off. Only adds its own part to the report
     udp       added after the review of T18: which share of 20-02's UDP flood each model flags at its old cut-off. Only adds its own part, trains nothing
T23 saved only seed 42 of the winner, so its five models are built again. Both scoring steps stop unless every count equals T23's report.

What the rules written beforehand (2026-12-28, T26) leave open was decided here, before the first run:
- Score: the winner's log-odds; for the paper's models rawPrediction[1] - rawPrediction[0]. Probabilities would round to exactly 0 or 1. Above 0 is
  what Spark calls an attack at its usual cut-off of 0.5; this is checked for every flow.
- A flow is an attack if its score is above the cut-off. The new cut-off is detector.cutoff_for, untouched: at most 0.5% of the calibration flows are
  above it. With 100 flows that is none of them, so the cut-off is the highest score among them.
- 03-11: the earliest 10% of the benign flows calibrate. Every flow after the last of them is a test flow; attack flows up to then are left out.
  This is no calm period: attacks run at the same time, and somebody has to know which flows are normal.
- 20-02: the clock is corrected as in T15 (12 hours more for everything stamped before 08:28:00). All prepared flows before T15's first attack flow
  calibrate, the rest is the test. The attack labels serve only to find that moment.
- Flows with the same time stay in the order of the prepared file.
- The test flows are the same for every calibration size and for the old cut-off.
- "1% and 5% attack flows" are shares of the finished calibration set, added to the clean flows. One draw for all models, seed 42; the 1% are part of
  the 5%. On 03-11 they come from the attack flows left out. On 20-02 nothing was left out: the whole 5% draw is removed from the test, for the clean
  cut-off in that comparison too.
- "The paper's best model": the one with the highest median balanced accuracy, picked for each day and each cut-off anew, so that the winner always
  meets the strongest of them.
"""
import argparse
import datetime
import json
import os
import statistics
import sys

import numpy as np
import pandas as pd

import detector as d
import final_detector as final

SCORES = "data/local_cutoff"
T23, T15 = "docs/results/detector_final.json", "docs/results/watch_crowd.json"
FOLDERS = {"03-11": final.OURS, "20-02": final.THEIRS}
PAPER_MODELS = ["logistic_regression", "svm", "random_forest", "xgboost", "naive_bayes"]
SIZES = [100, 500, 1000, 2000]
MIXES = [0.01, 0.05]
CAVEATS = {"03-11": "the idea comes from a diagnosis that read 03-11, so a good result here is a repair on a known case; and somebody has to know that the calibration flows are normal",
           "20-02": "another network, the harder test: a real calm period, no labels needed but to know when it ends"}


def event_time(day, stamps):
    if day != "20-02":
        return pd.to_datetime(stamps)
    from watch_crowd import CAPTURE_START
    time = pd.to_datetime(stamps, format="%d/%m/%Y %H:%M:%S")
    return time.where(time.dt.strftime("%H:%M:%S") >= CAPTURE_START[day], time + pd.Timedelta(hours=12))


def split(table, calm_end=None):
    """Row numbers: calibration (earliest first), test, and the attack flows that are left out."""
    time, attack = table["time"], table["is_attack"].to_numpy() == 1
    order = np.argsort(time.to_numpy(), kind="stable")
    if calm_end is None:
        benign = order[~attack[order]]
        calibration = benign[:len(benign) // 10]
        early = (time <= time.iloc[calibration[-1]]).to_numpy()
        later = np.setdiff1d(benign, calibration)
        return calibration, np.sort(np.concatenate([later, np.flatnonzero(attack & ~early)])), np.flatnonzero(attack & early)
    calm = (time < calm_end).to_numpy()
    if attack[calm].any():
        raise SystemExit("Attack flows in the calm period")
    return order[calm[order]], np.flatnonzero(~calm), np.array([], int)


def mixed(calibration, pool, share, seed=42):
    """Attack flows to add so that they are this share of the finished set. A smaller share is part of a larger one."""
    wanted = round(share * len(calibration) / (1 - share))
    if wanted > len(pool):
        raise SystemExit(f"Only {len(pool)} attack flows to mix in, {wanted} wanted")
    return np.random.default_rng(seed).permutation(pool)[:wanted]


def spread(values):
    return {"median": statistics.median(values), "lowest": min(values), "highest": max(values)}


def together(runs):
    """runs: one result per seed."""
    out = {n: spread([r[n] for r in runs]) for n in ("fp", "fn", "balanced_accuracy", "false_positive_rate", "false_negative_rate")}
    out["median_recall_by_attack"] = {a: statistics.median(r["recall_by_attack"][a] for r in runs) for a in runs[0]["recall_by_attack"]}
    return out


def judge(table, rows, score, limit):
    return final.count(table.iloc[rows], score[rows] > limit)


def tenths(table, test):
    """The benign test flows in time order, in ten equal parts."""
    benign = test[table["is_attack"].to_numpy()[test] == 0]
    return np.array_split(benign[np.argsort(table["time"].to_numpy()[benign], kind="stable")], 10)


def best_of_paper(models, cut_off):
    return max(PAPER_MODELS, key=lambda m: models[m][cut_off]["balanced_accuracy"]["median"])


def evaluate_day(table, scores, old_limits, calm_end=None, drift=False):
    """scores and old_limits: {model: {seed: ...}}. The table has time, attack and is_attack in the order of the scores."""
    table = table.assign(attack=table["attack"].astype("category"))
    calibration, test, left_out = split(table, calm_end)
    time, attack = table["time"], table["is_attack"].to_numpy() == 1
    clock = lambda row: str(time.iloc[row])
    seconds = lambda rows: (time.iloc[rows[-1]] - time.iloc[rows[0]]).total_seconds()
    pool = left_out if len(left_out) else test[attack[test]]
    draws = {share: mixed(calibration, pool, share) for share in MIXES}
    fair_test = np.setdiff1d(test, draws[max(MIXES)])  # equal to test where the mixed-in flows were left out anyway
    sizes = {**{str(n): calibration[:n] for n in SIZES}, "all": calibration}
    types = lambda rows: {str(a): int(n) for a, n in table["attack"].iloc[rows].value_counts().items() if n}
    report = {"calibration": {"flows": len(calibration), "from": clock(calibration[0]), "to": clock(calibration[-1]),
                              "seconds_covered": {n: seconds(rows) for n, rows in sizes.items()}},
              "test": {"flows": len(test), "by_type": types(test)}, "attack_flows_left_out": types(left_out),
              "mixed_in": {str(s): {"attack_flows": len(r), "by_type": types(r)} for s, r in draws.items()},
              "test_without_mixed_in_flows": types(fair_test), "models": {}}
    parts = tenths(table, test)
    if drift:
        report["tenths_of_later_benign_flows"] = [{"flows": len(p), "from": clock(p[0]), "to": clock(p[-1])} for p in parts]
    for model, by_seed in scores.items():
        runs = {}
        for seed, score in by_seed.items():
            old, new = old_limits[model][seed], d.cutoff_for(score[calibration])
            add = lambda name, rows, limit: runs.setdefault(name, []).append({**judge(table, rows, score, limit), "seed": seed, "cut_off": limit})
            add("old", test, old)
            for n, rows in sizes.items():
                add("new" if n == "all" else f"new_{n}", test, d.cutoff_for(score[rows]))
            runs["new"][-1]["share_of_calibration_flagged"] = float((score[calibration] > new).mean())
            runs["old"][-1]["share_of_calibration_flagged"] = float((score[calibration] > old).mean())
            add("clean", fair_test, new)
            for share, rows in draws.items():
                add(f"mixed_{share}", fair_test, d.cutoff_for(score[np.concatenate([calibration, rows])]))
            if drift:
                for name, limit in (("old", old), ("new", new)):
                    runs.setdefault(f"drift_{name}", []).append([float((score[p] > limit).mean()) for p in parts])
        found = report["models"][model] = {name: together(r) for name, r in runs.items() if not name.startswith("drift")}
        for name in ("old", "new"):
            found[name]["seeds"] = runs[name]
            if drift:
                found[name]["false_alarm_rate_per_tenth"] = [statistics.median(x) for x in zip(*runs[f"drift_{name}"])]
        found["new_against_its_own_old"] = d.verdict(*[[(r["fp"], r["fn"]) for r in runs[name]] for name in ("new", "old")])
    report["verdicts"] = verdicts(report["models"])
    return report


def verdicts(models):
    """The winner with its new cut-off against each of the paper's models, with their old and with their new one, by the rule of T23."""
    pairs = lambda model, cut_off: [(r["fp"], r["fn"]) for r in models[model][cut_off]["seeds"]]
    out = {}
    for cut_off in ("old", "new"):
        best = best_of_paper(models, cut_off)
        every = {m: d.verdict(pairs("winner", "new"), pairs(m, cut_off)) for m in PAPER_MODELS}
        out[f"against_{cut_off}_cut_offs"] = {"papers_best": best, "verdict": every[best], "each_model": every}
    return out


def load_day(day, columns=()):
    table = pd.read_parquet(os.path.join(FOLDERS[day], f"day={day}"), columns=[*columns, "timestamp", "attack", "is_attack"])
    table["time"] = event_time(day, table["timestamp"])
    return table.drop(columns="timestamp")


def check(name, seed, table, flagged, expected):
    """The scores must come from the very models that T23 reported."""
    attack = table["is_attack"].to_numpy() == 1
    found = {"fp": int((flagged & ~attack).sum()), "fn": int((~flagged & attack).sum())}
    wanted = {k: expected[k] for k in found}
    if found != wanted:
        raise SystemExit(f"{name}, seed {seed}: {found}, but T23 reported {wanted}")
    print(f"  {name:<30} seed {seed} as in T23: {found}", flush=True)


def store(day, model, seed, score):
    folder = os.path.join(SCORES, day)
    os.makedirs(folder, exist_ok=True)
    np.save(os.path.join(folder, f"{model}_{seed}.npy"), score)


def winner(args):
    with open(T23) as f:
        expected = json.load(f)["winner"]
    chosen = final.read_winner()
    first = final.read(final.OURS, "01-12", chosen)
    days = {day: final.read(folder, day, chosen) for day, folder in FOLDERS.items()}
    for seed in final.SEEDS:
        model = final.Detector(chosen, first, seed)
        for day, table in days.items():
            wanted = expected["unseen_day" if day == "03-11" else "other_network_20-02"][str(seed)]
            if model.limit != wanted["cut_off_score"]:
                raise SystemExit(f"Seed {seed}: cut-off {model.limit}, but T23 had {wanted['cut_off_score']}")
            score = model.score(table)
            check(f"winner {day}", seed, table, score > model.limit, wanted)
            store(day, "winner", seed, score)


def paper(args):
    from pyspark.ml import PipelineModel
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F
    from paper_models import FEATURES
    with open(T23) as f:
        expected = json.load(f)["paper"]["unseen_day"]
    spark = final.spark_session("local_cutoff")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    for day in FOLDERS:
        table = load_day(day, FEATURES)
        os.makedirs(SCORES, exist_ok=True)
        path = os.path.join(SCORES, f"features_{day}.parquet")
        table[FEATURES].assign(row=np.arange(len(table))).to_parquet(path)
        flows = spark.read.parquet(path).repartition(8).cache()
        for seed in final.SEEDS:
            for name in PAPER_MODELS:
                model = PipelineModel.load(os.path.join(final.PAPER_FOLDER, "unseen_day", str(seed), name))
                raw = vector_to_array("rawPrediction")
                found = model.transform(flows).select("row", "prediction", (raw[1] - raw[0]).alias("score")).toPandas().sort_values("row")
                score, says = found["score"].to_numpy(), found["prediction"].to_numpy() == 1
                if len(score) != len(table) or not np.isfinite(score).all() or ((score > 0) != says).any():
                    raise SystemExit(f"{name}, seed {seed}, {day}: a score above 0 is not the same as Spark's answer")
                if day == "03-11":
                    check(f"{name} {day}", seed, table, says, expected[name][str(seed)])
                store(day, name, seed, score)
            print(f"  {day} seed {seed}: scores of all five models saved", flush=True)
        flows.unpersist()
        os.remove(path)
    spark.stop()


def evaluate(args):
    with open(T23) as f:
        t23 = json.load(f)["winner"]["unseen_day"]
    with open(T15) as f:
        first_attack = json.load(f)["days"]["20-02"]["first_attack_flow"]
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "seeds": final.SEEDS, "seed_of_mixed_in_flows": 42,
              "false_alarm_rate_asked_for": d.FALSE_ALARM_RATE, "calm_period_ends": f"20-02 {first_attack}, from {T15}", "caveats": CAVEATS, "days": {}}
    old = {m: {s: 0.0 for s in final.SEEDS} for m in PAPER_MODELS}
    old["winner"] = {s: t23[str(s)]["cut_off_score"] for s in final.SEEDS}
    for day in FOLDERS:
        scores = saved_scores(day)
        calm_end = pd.Timestamp(f"2018-02-20 {first_attack}") if day == "20-02" else None
        r = report["days"][day] = evaluate_day(load_day(day), scores, old, calm_end, drift=day == "03-11")
        show(day, r)
    with open(args.report, "w") as f:
        json.dump(report, f, indent=1)
        f.write("\n")
    print(f"Saved {args.report}")
    figure(args)


def ranking_of_day(table, scores, calm_end=None):
    """Area under the ROC curve on the test flows of evaluate_day, per seed. 0.5 is guessing."""
    from sklearn.metrics import roc_auc_score
    _, test, _ = split(table, calm_end)
    attack = table["is_attack"].to_numpy()[test]
    found = {m: {str(s): float(roc_auc_score(attack, score[test])) for s, score in by_seed.items()} for m, by_seed in scores.items()}
    return {m: {**spread(list(x.values())), "seeds": x} for m, x in found.items()}


def saved_scores(day):
    return {m: {s: np.load(os.path.join(SCORES, day, f"{m}_{s}.npy")) for s in final.SEEDS} for m in ["winner", *PAPER_MODELS]}


def ranking(args):
    with open(args.report) as f:
        report = json.load(f)
    end = pd.Timestamp("2018-02-20 " + report["calm_period_ends"].split()[1].rstrip(","))
    days = {day: ranking_of_day(load_day(day), saved_scores(day), end if day == "20-02" else None) for day in FOLDERS}
    report["ranking"] = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
                         "measure": "area under the ROC curve, test flows of T26, 0.5 is guessing", "days": days}
    with open(args.report, "w") as f:
        json.dump(report, f, indent=1)
        f.write("\n")
    for day, models in days.items():
        for m, x in models.items():
            print(f"  {day} {m:<20} {x['median']:.6f} ({x['lowest']:.6f} to {x['highest']:.6f})")
    print(f"Added the ranking to {args.report}")


def udp_of_day(table, scores, old_limits):
    """The labels call both floods of 20-02 LOIC-HTTP, but one of them is all UDP (protocol 17). Recall of each part at the old cut-off."""
    attack, udp = table["is_attack"].to_numpy() == 1, table["protocol"].to_numpy() == 17
    parts = {"udp_flood": attack & udp, "http_flood": attack & ~udp}
    out = {"flows_in_the_sample": {n: int(p.sum()) for n, p in parts.items()}, "models": {}}
    for model, by_seed in scores.items():
        out["models"][model] = {}
        for name, part in parts.items():
            caught = {str(s): int((score[part] > old_limits[model][s]).sum()) for s, score in by_seed.items()}
            middle = spread(list(caught.values()))
            out["models"][model][name] = {"caught": {**middle, "seeds": caught}, "median_recall": round(middle["median"] / int(part.sum()), 4)}
    return out


def old_cut_offs():
    with open(T23) as f:
        t23 = json.load(f)["winner"]["unseen_day"]
    return {**{m: {s: 0.0 for s in final.SEEDS} for m in PAPER_MODELS}, "winner": {s: t23[str(s)]["cut_off_score"] for s in final.SEEDS}}


def udp(args):
    with open(args.report) as f:
        report = json.load(f)
    found = udp_of_day(load_day("20-02", ["protocol"]), saved_scores("20-02"), old_cut_offs())
    for m, x in found["models"].items():  # both parts together must be the misses already in the report
        for r in report["days"]["20-02"]["models"][m]["old"]["seeds"]:
            both = sum(x[part]["caught"]["seeds"][str(r["seed"])] for part in x)
            if both != sum(found["flows_in_the_sample"].values()) - r["fn"]:
                raise SystemExit(f"{m}, seed {r['seed']}: {both} attack flows caught, but the report misses {r['fn']}")
    report["udp_flood"] = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "day": "20-02", "cut_off": "old", **found}
    with open(args.report, "w") as f:
        json.dump(report, f, indent=1)
        f.write("\n")
    print(json.dumps(report["udp_flood"], indent=1))
    print(f"Added the UDP flood to {args.report}")


def show(day, r):
    print(f"\n{day}  {CAVEATS[day]}\n  calibration {r['calibration']}\n  test {r['test']}\n  left out {r['attack_flows_left_out']}\n  mixed in {r['mixed_in']}")
    for model, cuts in r["models"].items():
        for name, x in cuts.items():
            if isinstance(x, dict):
                print(f"  {model:<20} {name:<11} " + " | ".join(f"{n} {x[k]['median']:,} ({x[k]['lowest']:,} to {x[k]['highest']:,})"
                      for n, k in (("fp", "fp"), ("fn", "fn"), ("balanced", "balanced_accuracy"))), flush=True)
        print(f"  {model:<20} new against its own old: {cuts['new_against_its_own_old']}")
    print("  Verdicts:", json.dumps(r["verdicts"], indent=1))


def figure(args):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from paper_figures import GRID, INK, NAMES, SOFT
    with open(args.report) as f:
        days = json.load(f)["days"]
    titles = {"03-11": "03-11, same network (a repair on a known case)", "20-02": "20-02, another network"}
    markers = {"winner": "o", "logistic_regression": "X", "svm": "D", "random_forest": "^", "xgboost": "s", "naive_bayes": "v"}
    fig, axes = plt.subplots(1, 2, figsize=(12.5, 6), layout="constrained")
    for ax, (day, r) in zip(axes, days.items()):
        for model, cuts in r["models"].items():
            new = model == "winner"
            colour = "#257de0" if new else "#8a8a8a"
            (x0, y0), (x1, y1) = [(cuts[c]["fp"]["median"], cuts[c]["fn"]["median"]) for c in ("old", "new")]
            ax.plot([x0, x1], [y0, y1], "-", color=colour, linewidth=2, alpha=0.6, zorder=2)
            ax.plot(x0, y0, markers[model], color="white", markeredgecolor=colour, markeredgewidth=1.8, markersize=9, zorder=3)
            ax.plot(x1, y1, markers[model], color=colour, markeredgecolor="white", markeredgewidth=1.2, markersize=10, zorder=4)
            end, offset, ha, text = LABELS.get((day, model), ("new", (11, 0), "left", NAMES.get(model, "T23 winner")))
            ax.annotate(text, (x1, y1) if end == "new" else (x0, y0), offset, textcoords="offset points", ha=ha, va="center", color=INK,
                        fontsize=10, fontweight="bold" if new else "normal")
        attacks = sum(n for a, n in r["test"]["by_type"].items() if a != "benign")
        ax.set_xscale("symlog", linthresh=1)  # a count of 0 has a place on this axis
        if day == "20-02":  # nothing below half of the attacks here, so a logarithmic axis would hide the differences
            ax.set_ylim(0, 1.12 * attacks)
            ax.yaxis.set_major_formatter(lambda y, _: f"{y:,.0f}")
        else:
            ax.set_yscale("symlog", linthresh=1)
        ax.set_xlabel(f"False alarms, of {r['test']['by_type']['benign']:,} benign test flows", color=SOFT)
        ax.set_ylabel(f"Missed attacks, of {attacks:,} attack test flows", color=SOFT)
        ax.set_title(titles[day], color=INK, fontsize=11, loc="left")
        ax.grid(color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, which="both", colors=SOFT)
        ax.margins(x=0.2 if day == "20-02" else 0.32, **({} if day == "20-02" else {"y": 0.12}))
    fig.suptitle("Old cut-off (hollow) and new cut-off from local normal traffic (filled), median of 5 seeds\n"
                 "All axes are logarithmic except the missed attacks on the right; nearer to the lower left corner is better", color=INK, fontsize=12, x=0.01, ha="left")
    os.makedirs(os.path.dirname(args.figure), exist_ok=True)
    fig.savefig(args.figure, dpi=200, facecolor="white")


# (day, model): beside which marker the name stands and where, only to keep names apart. On 20-02 the filled markers share one line.
LABELS = {("03-11", "svm"): ("new", (-11, 3), "right", "SVM"), ("03-11", "logistic_regression"): ("new", (-11, -3), "right", "Logistic Regression"),
          ("20-02", "winner"): ("old", (4, -17), "center", "T23 winner"), ("20-02", "xgboost"): ("old", (-11, -8), "right", "XGBoost"),
          ("20-02", "random_forest"): ("old", (11, 9), "left", "Random Forest"), ("20-02", "naive_bayes"): ("old", (0, 16), "center", "Naive Bayes"),
          ("20-02", "logistic_regression"): ("old", (0, -17), "center", "Logistic Regression, SVM"), ("20-02", "svm"): ("old", (0, 0), "center", "")}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=("winner", "paper", "evaluate", "figure", "ranking", "udp"))
    ap.add_argument("--report", default="docs/results/local_cutoff.json")
    ap.add_argument("--figure", default="docs/figures/local_cutoff.png")
    args = ap.parse_args()
    {"winner": winner, "paper": paper, "evaluate": evaluate, "figure": figure, "ranking": ranking, "udp": udp}[args.step](args)


if __name__ == "__main__":
    main()
