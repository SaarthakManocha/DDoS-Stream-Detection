"""T23, step 2: the winner of the search against the paper's six models. Run only after docs/results/detector_search.json is committed.

Run, in this order, Kafka stopped (docker compose run --rm --no-deps spark python src/final_detector.py ...):
     export    the winner trained on all of 01-12 as a Spark pipeline; must equal the search version on 20,000 flows of 01-12
     test      the winner, 5 seeds: trained on 01-12, tested on 03-11 and, unchanged, on 20-02 of the other network; and the same day 70/30
     paper     the paper's six models again (paper_models.run, untouched), the same 5 seeds
     equal     Spark pipeline and search version once more, on 20,000 flows of 03-11 and on all of it
     speed     training time without Spark and scoring speed as Spark pipelines, all seven, one after the other, 3 rounds
     diagnose  why: the same model (seed 42) at other cut-offs. Reads 03-11, so it explains the result and is none itself
     summary   medians, ranges, the verdict by the rule fixed beforehand, and the figure
The winner is read from the search report. There is no option to try another one here.
A seed shuffles the training rows and is given to the model. So a range over 5 seeds shows randomness and row order, not other data.
The same-day result of the winner is not independent: the search was scored on a sample of the same last 30%.
"""
import argparse
import datetime
import json
import os
import statistics
import sys
import time

import numpy as np
import pandas as pd

import detector as d

SEARCH = "docs/results/detector_search.json"
SEEDS = [42, 43, 44, 45, 46]
THREADS = 8
OURS, THEIRS = "data/processed", "data/processed_ids2018"
PAPER_FOLDER, OWN_FOLDER = "data/models/detector/paper", "data/models/detector/own"
CAVEAT = "chosen on 01-12, but the ideas were formed by people who had seen 03-11"


def setting_of(family, text):
    return next(s for s in d.FAMILIES[family] if ", ".join(f"{k} {v}" for k, v in s.items()) == text)


def read_winner(path=SEARCH):
    """The committed winner: how to combine, the cut-off, and its one or two members as (family, setting, columns)."""
    with open(path) as f:
        search = json.load(f)
    winner = search["winner"]
    parts = [search["best_logistic_regression"], search["best_xgboost"]] if winner["model"] in (d.MEAN, d.BOTH) else [winner]
    return {"kind": winner["model"], "cut_off": winner["cut_off"],
            "members": [(p["model"], setting_of(p["model"], p["setting"]), search["feature_sets"][p["features"]]) for p in parts]}


def time_rank(table):
    """Same as percent_rank in train.split_by_time: 0 is the earliest flow of its type, 1 the latest."""
    groups = pd.to_datetime(table["timestamp"]).groupby(table["attack"])
    return (groups.rank(method="min") - 1) / (groups.transform("size") - 1)


def read(folder, day, winner):
    columns = sorted({c for _, _, columns in winner["members"] for c in columns} - set(d.PORT_GROUPS) | {d.PORT})
    table = pd.read_parquet(os.path.join(folder, f"day={day}"), columns=[*columns, "timestamp", "attack", "is_attack"])
    return d.add_port_groups(table)


class Detector:
    def __init__(self, winner, table, seed, threads=THREADS):
        held = np.zeros(len(table), bool)
        if winner["cut_off"] != d.CUTOFFS[0]:  # the last tenth of the benign flows only sets the cut-off, as in the search
            held = ((table["is_attack"] == 0) & (time_rank(table) >= 0.9)).to_numpy()
        order = np.random.default_rng(seed).permutation(np.flatnonzero(~held))
        y = table["is_attack"].to_numpy()[order]
        self.kind, self.members, self.seconds = winner["kind"], [], 0.0
        for family, setting, columns in winner["members"]:
            x = table[columns].to_numpy("float64")[order]
            self.members.append((d.fit(family, setting, columns, x, y, seed, threads), columns))
            self.seconds += self.members[-1][0].seconds
        self.limit = d.cutoff_for(self.score(table[held])) if held.any() else d.middle(self.kind)
        self.rows, self.held_back = len(order), int(held.sum())

    def score(self, table):
        scores = [model.score(table[columns].to_numpy("float64")) for model, columns in self.members]
        return d.combine(self.kind, *scores) if len(scores) == 2 else scores[0]

    def flags(self, table):
        return self.score(table) > self.limit


def count(table, flagged):
    from paper_models import all_metrics
    attack = table["is_attack"].to_numpy() == 1
    tp, fp = int((attack & flagged).sum()), int((~attack & flagged).sum())
    recall = {a: round(float(flagged[(table["attack"] == a).to_numpy()].mean()), 4) for a in sorted(set(table["attack"][attack]))}
    return {**all_metrics(tp, fp, int((~attack).sum()) - fp, int(attack.sum()) - tp), "recall_by_attack": recall}


def line(name, seed, r):
    print(f"  {name:<20} seed {seed} | false alarms {r['fp']:>6,} missed {r['fn']:>7,} balanced {r['balanced_accuracy']}", flush=True)


def test(report, args):
    winner = read_winner()
    first, second, other = read(OURS, "01-12", winner), read(OURS, "03-11", winner), read(THEIRS, "20-02", winner)
    early = (time_rank(first) < 0.7).to_numpy()
    found = report["winner"] = {"unseen_day": {}, "same_day": {}, "other_network_20-02": {}}
    for seed in SEEDS:
        for test_name, train, tests in (("unseen_day", first, {"unseen_day": second, "other_network_20-02": other}),
                                        ("same_day", first[early], {"same_day": first[~early]})):
            model = Detector(winner, train, seed)
            for name, table in tests.items():
                r = found[name][str(seed)] = {**count(table, model.flags(table)), "cut_off_score": model.limit, "training_rows": model.rows,
                                              "benign_held_back": model.held_back, "training_seconds": round(model.seconds, 2),
                                              "notes": [m.notes for m, _ in model.members]}
                line(name, seed, r)


def spark_session(name):
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName(name).master("local[*]").config("spark.driver.memory", "4g")
             .config("spark.sql.shuffle.partitions", "16").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def paper(report, args):
    import paper_models
    from pyspark.sql import functions as F
    from train import split_by_time
    spark = spark_session("final_detector")
    first, second = [spark.read.parquet(os.path.join(OURS, f"day={day}")) for day in ("01-12", "03-11")]
    found = report["paper"] = {"unseen_day": {}, "same_day": {}}
    for seed in SEEDS:
        for name, (train, tested) in {"unseen_day": (first, second), "same_day": split_by_time(first, 0.7)}.items():
            print(f"{name}, seed {seed}", flush=True)
            shuffled = train.orderBy(F.rand(seed))
            r = paper_models.run(shuffled, tested, paper_models.FEATURES, seed, os.path.join(PAPER_FOLDER, name, str(seed)))["results"]
            for model in paper_models.MODELS:
                found[name].setdefault(model, {})[str(seed)] = r[model]
            save(report, args.report)
    spark.stop()


def save(report, path):
    report.update(command_last_step="python " + " ".join(sys.argv), date=datetime.date.today().isoformat(), seeds=SEEDS, caveat=CAVEAT)
    with open(path, "w") as f:
        json.dump(report, f, indent=1)
        f.write("\n")


def number(x):
    return f"({float(x)!r}D)"


def to_spark(spark, detector):
    """The trained XGBoost as a Spark pipeline of its own: nothing is trained again.
    1. SQL: fill, scale, exactly as the search version. 2. XGBoost with the same trees. 3. A Logistic Regression that was never trained: it
    passes XGBoost's log-odds on unchanged (coefficients 0 and 1) and only sets the cut-off, because XGBoost's Spark model always cuts at 0.5."""
    from pyspark.ml import PipelineModel
    from pyspark.ml.classification import LogisticRegressionModel
    from pyspark.ml.feature import SQLTransformer, VectorAssembler
    from pyspark.ml.linalg import Vectors
    from pyspark.ml.common import _py2java
    from xgboost.spark import SparkXGBClassifier, SparkXGBClassifierModel
    if detector.kind != d.XGB:
        raise SystemExit(f"Not built for {detector.kind}: the winner is XGBoost")
    (fitted, columns), = detector.members
    ready, parts = fitted.prepare, []
    for i, c in enumerate(columns):
        low_high = d.PORT_GROUPS.get(c)
        value = (f"CAST({d.PORT} BETWEEN {low_high[0]} AND {low_high[1]} AS DOUBLE)" if low_high
                 else f"COALESCE(NANVL(CAST({c} AS DOUBLE), CAST(NULL AS DOUBLE)), {number(ready.median[i])})")
        if ready.log[i]:
            value = f"SIGNUM({value}) * LOG1P(ABS({value}))"
        parts.append(f"({value} - {number(ready.mean[i])}) / {number(ready.std[i])} AS {c}_ready")
    # The untrained XGBoost of Spark only lends its settings, as its own fit() does.
    trees = SparkXGBClassifier(features_col="features", raw_prediction_col="trees_raw", probability_col="trees_probability",
                               prediction_col="trees_prediction")._copyValues(SparkXGBClassifierModel(fitted.model))
    # XGBoost's scores have 32 bits. Half a step above the cut-off, "larger than" means the same with 64 bits and any rounding.
    limit = np.float32(detector.limit)
    limit = (float(limit) + float(np.nextafter(limit, np.float32(np.inf)))) / 2
    java = spark._jvm.org.apache.spark.ml.classification.LogisticRegressionModel("cut_off", _py2java(spark.sparkContext, Vectors.dense([0.0, 1.0])), 0.0)
    cut = LogisticRegressionModel(java)
    cut._set(featuresCol="trees_raw", threshold=float(d.sigmoid(limit)))
    return PipelineModel([SQLTransformer(statement=f"SELECT *, {', '.join(parts)} FROM __THIS__"),
                          VectorAssembler(inputCols=[f"{c}_ready" for c in columns], outputCol="features"), trees, cut])


def same_answers(detector, pipeline, spark, path, rows=None):
    """Both versions on the same flows, in the same order."""
    table = d.add_port_groups(pd.read_parquet(path))
    if rows:
        table = table.sample(rows, random_state=42)
    table = table.reset_index(drop=True)
    columns = sorted({c for _, cs in detector.members for c in cs} - set(d.PORT_GROUPS) | {d.PORT})
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    folder = os.path.join(OWN_FOLDER, "check.parquet")
    table[columns].assign(row=np.arange(len(table))).to_parquet(folder)
    found = pipeline.transform(spark.read.parquet(folder)).select("row", "prediction", "trees_raw").toPandas().sort_values("row")
    os.remove(folder)
    here, there = detector.score(table), np.array([v[1] for v in found["trees_raw"]])
    differ = int(((here > detector.limit) != (found["prediction"].to_numpy() == 1)).sum())
    print(f"  {path}: {len(table):,} flows, {differ} answered differently, largest difference of a score {np.abs(here - there).max()}", flush=True)
    return {"flows": len(table), "different_answers": differ, "largest_difference_of_a_score": float(np.abs(here - there).max()),
            **{k: v for k, v in count(table, found["prediction"].to_numpy() == 1).items() if k in ("fp", "fn")}}


def export(report, args):
    import joblib
    from pyspark.ml import PipelineModel
    winner = read_winner()
    detector = Detector(winner, read(OURS, "01-12", winner), SEEDS[0])
    os.makedirs(OWN_FOLDER, exist_ok=True)
    joblib.dump(detector, os.path.join(OWN_FOLDER, "search_version.joblib"))
    spark = spark_session("final_detector")
    to_spark(spark, detector).write().overwrite().save(os.path.join(OWN_FOLDER, "pipeline"))
    loaded = PipelineModel.load(os.path.join(OWN_FOLDER, "pipeline"))
    report["same_answers"] = {"01-12, 20,000 flows": same_answers(detector, loaded, spark, f"{OURS}/day=01-12", 20000)}
    spark.stop()


def equal(report, args):
    import joblib
    from pyspark.ml import PipelineModel
    detector = joblib.load(os.path.join(OWN_FOLDER, "search_version.joblib"))
    spark = spark_session("final_detector")
    loaded = PipelineModel.load(os.path.join(OWN_FOLDER, "pipeline"))
    for name, rows in (("03-11, 20,000 flows", 20000), ("03-11, all flows", None)):
        report["same_answers"][name] = same_answers(detector, loaded, spark, f"{OURS}/day=03-11", rows)
    spark.stop()


def speed(report, args):
    from pyspark.ml import PipelineModel
    from pyspark.sql import functions as F
    from paper_models import FEATURES, MODELS
    from training_times import models_without_spark
    found = report["speed"] = {"threads": THREADS, "rounds": args.rounds, "training_seconds_without_spark": {},
                               "spark_flows_per_second": {}, "note": "training: fit() alone, rows filled and scaled before; the winner has 60 columns, "
                               "the paper's models 20. Scoring: saved pipelines on all 03-11 flows in memory, a warm-up round not counted."}
    train = pd.read_parquet("data/with_without/train_100")
    x, y, weight = np.ascontiguousarray(train[FEATURES].to_numpy()), train["is_attack"].to_numpy(), train["weight"].to_numpy()
    del train
    winner = read_winner()
    own = read(OURS, "01-12", winner)
    for number_ in range(args.rounds):
        for name in ["winner", *MODELS]:
            if name == "winner":
                seconds = Detector(winner, own, SEEDS[0]).seconds
            else:
                model = models_without_spark(SEEDS[0])[name]
                start = time.perf_counter()
                model.fit(x) if name == "k_means" else model.fit(x, y, sample_weight=weight)
                seconds = time.perf_counter() - start
            found["training_seconds_without_spark"].setdefault(name, []).append(round(seconds, 2))
            print(f"  training round {number_ + 1} {name:<20} {seconds:7.2f} s", flush=True)
    del x, own
    spark = spark_session("final_detector")
    flows = spark.read.parquet(f"{OURS}/day=03-11").select(*sorted({*FEATURES, *(c for _, _, cs in winner["members"] for c in cs)})).cache()
    rows = flows.count()
    models = {"winner": PipelineModel.load(os.path.join(OWN_FOLDER, "pipeline")),
              **{m: PipelineModel.load(f"data/models/paper/unseen_day/{m}") for m in MODELS}}
    for number_ in range(args.rounds + 1):
        for name, model in models.items():
            start = time.perf_counter()
            model.transform(flows).agg(F.sum("prediction")).collect()
            rate = round(rows / (time.perf_counter() - start))
            print(f"  scoring round {number_} {name:<20} {rate:>10,} flows a second", flush=True)
            if number_:
                found["spark_flows_per_second"].setdefault(name, []).append(rate)
    spark.stop()


def diagnose(report, args):
    import joblib
    detector = joblib.load(os.path.join(OWN_FOLDER, "search_version.joblib"))
    table = read(OURS, "03-11", read_winner())
    scores, attack = detector.score(table), table["is_attack"].to_numpy() == 1
    at = lambda limit: {"cut_off_as_probability": float(d.sigmoid(limit)), "false_alarms": int((scores[~attack] > limit).sum()),
                        "missed": int((scores[attack] <= limit).sum())}
    alarms = table[~attack & (scores > detector.limit)]
    report["diagnosis_on_03-11_seed_42"] = {
        "note": "found after the result, by looking at 03-11; not a result and not used to choose anything",
        "as_tested": at(detector.limit), "at_0.5": at(0.0), "at_0.5%_false_alarms_read_off_03-11": at(d.cutoff_for(scores[~attack])),
        "false_alarms_by_protocol": {str(int(k)): int(v) for k, v in alarms["protocol"].value_counts().items()},
        "benign_flows_by_protocol": {str(int(k)): int(v) for k, v in table["protocol"][~attack].value_counts().items()},
        "false_alarms_median": {c: float(alarms[c].median()) for c in ("flow_duration", "total_fwd_packets", "total_backward_packets")}}
    print(json.dumps(report["diagnosis_on_03-11_seed_42"], indent=1))


def middle_and_range(runs, *names):
    return {n: {"median": statistics.median(r[n] for r in runs), "lowest": min(r[n] for r in runs), "highest": max(r[n] for r in runs)}
            for n in names}


def summary(report, args):
    found = report["summary"] = {}
    for test_name in ("unseen_day", "same_day"):
        everything = {"winner": report["winner"][test_name], **report["paper"][test_name]}
        found[test_name] = {m: middle_and_range(list(runs.values()), "fp", "fn", "balanced_accuracy") for m, runs in everything.items()}
        for m, runs in everything.items():
            recalls = [r["recall_by_attack"] for r in runs.values()]
            found[test_name][m]["median_recall_by_attack"] = {a: statistics.median(r[a] for r in recalls) for a in recalls[0]}
    pairs = lambda runs: [(r["fp"], r["fn"]) for r in runs.values()]
    found["verdict_against_logistic_regression_on_03-11"] = d.verdict(pairs(report["winner"]["unseen_day"]),
                                                                       pairs(report["paper"]["unseen_day"]["logistic_regression"]))
    found["other_network_20-02"] = middle_and_range(list(report["winner"]["other_network_20-02"].values()), "fp", "fn", "balanced_accuracy")
    for test_name in ("unseen_day", "same_day"):
        print(test_name)
        for m, r in found[test_name].items():
            print(f"  {m:<20} " + " | ".join(f"{n} {v['median']:,} ({v['lowest']:,} to {v['highest']:,})" for n, v in r.items() if "median" in v))
    print("other network", found["other_network_20-02"], "\nVerdict:", found["verdict_against_logistic_regression_on_03-11"])
    figure(report, args.figure)


def figure(report, path):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from paper_figures import GRID, INK, NAMES, SOFT
    fig, ax = plt.subplots(figsize=(8.6, 5.8), layout="constrained")
    # Marker, and where each label goes: beside which seed's point (0 = fewest false alarms, -1 = most), and on which side of it.
    places = {"xgboost": ("s", [(-1, "right")]), "random_forest": ("^", [(0, "above")]), "svm": ("D", [(0, "left")]),
              "k_means": ("P", [(0, "right"), (-1, "above")]), "naive_bayes": ("v", [(0, "left")]), "logistic_regression": ("X", [(0, "left")]),
              "winner": ("o", [(-1, "right")])}
    sides = {"right": ((11, 0), "left", "center"), "left": ((-11, 0), "right", "center"), "above": ((0, 14), "center", "bottom")}
    for name, runs in {**report["paper"]["unseen_day"], "winner": report["winner"]["unseen_day"]}.items():
        new, (marker, labels) = name == "winner", places[name]
        points = sorted((r["fp"], r["fn"]) for r in runs.values())
        ax.plot(*zip(*points), marker, color="#257de0" if new else "#8a8a8a", markersize=9, alpha=0.75, markeredgecolor="white", markeredgewidth=1.2)
        for which, side in labels:
            offset, ha, va = sides[side]
            ax.annotate("New: XGBoost, 60 columns" if new else NAMES[name], points[which], offset, textcoords="offset points", ha=ha, va=va,
                        color=INK, fontsize=10, fontweight="bold" if new else "normal")
    ax.set(xscale="log", yscale="log")
    ax.set_xlabel("False alarms, of 56,965 benign flows", color=SOFT)
    ax.set_ylabel("Missed attacks, of 600,909 attack flows", color=SOFT)
    ax.set_title("Errors on the unseen day, 5 seeds each\nBoth axes are logarithmic; nearer to the lower left corner is better", color=INK, fontsize=12, loc="left")
    ax.grid(color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.spines[:].set_visible(False)
    ax.tick_params(length=0, which="both", colors=SOFT)
    ax.margins(x=0.12, y=0.1)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fig.savefig(path, dpi=200, facecolor="white")


STEPS = {"export": export, "test": test, "paper": paper, "equal": equal, "speed": speed, "diagnose": diagnose, "summary": summary}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=STEPS)
    ap.add_argument("--report", default="docs/results/detector_final.json")
    ap.add_argument("--figure", default="docs/figures/detector_errors.png")
    ap.add_argument("--rounds", type=int, default=3, help="for speed")
    args = ap.parse_args()
    report = {}
    if os.path.exists(args.report):
        with open(args.report) as f:
            report = json.load(f)
    STEPS[args.step](report, args)
    save(report, args.report)
    print(f"Saved {args.report}")


if __name__ == "__main__":
    main()
