"""T17: the paper's experiment. Its 20 features (Table 3) and its six models (Table 4) on our data.

Run: docker compose run --rm spark python src/paper_models.py

Four runs: same day (01-12, earliest 70% of each attack type trains, latest 30% tests) and unseen day
(train on 01-12, test on 03-11), each with and without Destination Port. With the port is the paper's setup.
Every model gets the same input: missing values become the training median, then each column is scaled to
mean 0 and standard deviation 1, both learned from training rows only. Nothing is tuned.
K-Means sees no labels. Its two clusters are named afterwards from the training rows; both can get the same name.
Each model is saved as one pipeline, loaded again and scored on the raw test rows, so later tasks score the same thing.
"""
import argparse
import datetime
import json
import os
import sys
from importlib.metadata import version

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LinearSVC, NaiveBayes
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import Imputer, SQLTransformer, StandardScaler, VectorAssembler
from pyspark.sql import SparkSession, functions as F

from train import add_weights, classifiers, evaluate, ratio, score, split_by_time

PORT = "destination_port"
# Table 3, in its order.
FEATURES = ["flow_duration", "flow_bytes_s", "flow_packets_s", "packet_length_mean", "packet_length_std",
            "fwd_packet_length_max", "fwd_packet_length_min", "fwd_packet_length_mean", "fwd_packet_length_std",
            "flow_iat_mean", "flow_iat_std", "flow_iat_max", "flow_iat_min", "fwd_iat_total", "fwd_iat_mean",
            "fwd_iat_std", "fwd_iat_max", "fwd_iat_min", PORT, "ack_flag_count"]
MODELS = ["xgboost", "random_forest", "svm", "k_means", "naive_bayes", "logistic_regression"]  # Table 4's order
LABELS = {0: "benign", 1: "attack"}


def six_models(seed):
    """Settings of the three earlier models as in train.py; library defaults for the rest unless given here."""
    common = {"featuresCol": "features", "labelCol": "is_attack", "weightCol": "weight"}
    models = {**classifiers(seed),
              "svm": LinearSVC(maxIter=100, **common),
              "naive_bayes": NaiveBayes(modelType="gaussian", **common),
              "k_means": KMeans(k=2, seed=seed, featuresCol="features", predictionCol="cluster")}
    return {name: models[name] for name in MODELS}


def preparation(cols):
    filled = [f"{c}_filled" for c in cols]
    return Pipeline(stages=[Imputer(strategy="median", inputCols=cols, outputCols=filled),
                            VectorAssembler(inputCols=filled, outputCol="unscaled"),
                            StandardScaler(inputCol="unscaled", outputCol="features", withMean=True, withStd=True)])


def name_clusters(counts, weights):
    """counts: {cluster: {0: benign rows, 1: attack rows}}. The class with the larger weighted share names it."""
    named = {}
    for cluster, n in sorted(counts.items()):
        benign, attack = (n.get(c, 0) * weights[c] for c in (0, 1))
        named[cluster] = {"benign_rows": n.get(0, 0), "attack_rows": n.get(1, 0),
                          "weighted_attack_share": ratio(attack, attack + benign),
                          "name": LABELS[int(attack > benign)]}
    return named


def cluster_stage(model, train):
    """The stage that turns a cluster number into 0 or 1, and what the clusters hold."""
    counts, weights = {}, {}
    for r in (model.transform(train).groupBy("cluster", "is_attack")
              .agg(F.count("*").alias("n"), F.first("weight").alias("w")).collect()):
        counts.setdefault(r["cluster"], {})[r["is_attack"]] = r["n"]
        weights[r["is_attack"]] = r["w"]
    named = name_clusters(counts, weights)
    attack = [str(c) for c, info in named.items() if info["name"] == "attack"]
    is_attack = f"cluster IN ({', '.join(attack)})" if attack else "false"
    return (SQLTransformer(statement=f"SELECT *, CASE WHEN {is_attack} THEN 1.0D ELSE 0.0D END AS prediction "
                                     "FROM __THIS__"), named)


def all_metrics(tp, fp, tn, fn):
    """The paper's five metrics, both error rates and balanced accuracy. Attack is the positive class."""
    base = score(tp, fp, tn, fn)
    return {"tp": tp, "fn": fn, "fp": fp, "tn": tn, "accuracy": ratio(tp + tn, tp + fp + tn + fn),
            "balanced_accuracy": round((tp / (tp + fn) + tn / (tn + fp)) / 2, 4),
            "precision": base["attack_precision"], "recall": base["attack_recall"],
            "specificity": base["benign_recall"], "f1": base["attack_f1"],
            "false_positive_rate": base["false_positive_rate"], "false_negative_rate": ratio(fn, tp + fn)}


def iterations(name, model):
    """How many steps the training took. LinearSVC and Logistic Regression may take 100 at most."""
    if name == "logistic_regression":
        return model.summary.totalIterations
    if name == "svm":
        return model.summary().totalIterations
    return model.summary.numIter if name == "k_means" else None


def settings(classifier):
    return {p.name: "NaN" if v != v else v for p, v in sorted(classifier.extractParamMap().items(), key=lambda kv: kv[0].name)
            if isinstance(v, (bool, int, float, str))}


def run(train, test, cols, seed, folder, only=MODELS):
    """Train the six models (or only some) on train, save them, and score the saved ones on test."""
    missing = [c for c in cols if c not in train.columns or c not in test.columns]
    if missing:
        raise SystemExit(f"Table 3 features not in the data: {', '.join(missing)}")
    train, n_train = add_weights(train.select(*cols, "is_attack"))
    test = test.select(*cols, "attack", "is_attack").cache()
    prepare = preparation(cols).fit(train)
    scaled = prepare.transform(train).select("features", "is_attack", "weight").cache()

    n_test = {r["is_attack"]: r["count"] for r in test.groupBy("is_attack").count().collect()}
    report = {"features": cols, "train_attack": n_train[1], "train_benign": n_train[0],
              "test_attack": n_test[1], "test_benign": n_test[0],
              "results": {"always_attack": all_metrics(n_test[1], n_test[0], 0, 0)}}
    for name, classifier in six_models(seed).items():
        if name not in only:
            continue
        model, extra = classifier.fit(scaled), {}
        stages = [*prepare.stages, model]
        if name == "k_means":
            stage, extra["clusters_in_training"] = cluster_stage(model, scaled)
            stages.append(stage)
        if (steps := iterations(name, model)) is not None:
            extra["iterations"] = steps
        path = os.path.join(folder, name)
        PipelineModel(stages).write().overwrite().save(path)
        found = evaluate(PipelineModel.load(path).transform(test))
        report["results"][name] = {**all_metrics(*[int(found[k]) for k in ("tp", "fp", "tn", "fn")]), **extra,
                                   "recall_by_attack": found["recall_by_attack"]}
        r = report["results"][name]
        print(f"  {name:<20} tp {r['tp']:>7,} fn {r['fn']:>7,} fp {r['fp']:>6,} tn {r['tn']:>6,} | accuracy "
              f"{r['accuracy']} balanced {r['balanced_accuracy']} precision {r['precision']} recall {r['recall']} "
              f"specificity {r['specificity']} f1 {r['f1']} {extra or ''}", flush=True)
    scaled.unpersist()
    test.unpersist()
    return report


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--train-share", type=float, default=0.7)
    ap.add_argument("--models", default="data/models/paper")
    ap.add_argument("--report", default="docs/results/paper_models.json")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--driver-memory", default="4g")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("paper_models").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "16")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    first, second = [spark.read.parquet(os.path.join(args.data, f"day={d}")) for d in ("01-12", "03-11")]
    tests = {"same_day": split_by_time(first, args.train_share), "unseen_day": (first, second)}
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "seed": args.seed, "xgboost_version": version("xgboost-cpu"),
              "spark_settings": {**{k: spark.conf.get(k) for k in ("spark.master", "spark.driver.memory",
                                                                 "spark.sql.shuffle.partitions")},
                                 "default parallelism": spark.sparkContext.defaultParallelism},
              "model_settings": {n: settings(c) for n, c in six_models(args.seed).items()}, "runs": {}}
    os.makedirs(os.path.dirname(args.report) or ".", exist_ok=True)
    for port in (True, False):
        for test_name, (train, test) in tests.items():
            name = test_name + ("" if port else "_no_port")
            print(f"\n{name}", flush=True)
            cols = [c for c in FEATURES if port or c != PORT]
            report["runs"][name] = run(train, test, cols, args.seed, os.path.join(args.models, name))
            with open(args.report, "w") as f:  # after every run, so that a crash loses only one
                json.dump(report, f, indent=2)
                f.write("\n")
    print(f"\nAttacks were downsampled, so accuracy, precision and F1 depend on the sample. Saved {args.report}")
    spark.stop()


if __name__ == "__main__":
    main()
