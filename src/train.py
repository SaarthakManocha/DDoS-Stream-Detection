"""Stage 2: train Logistic Regression, Random Forest and XGBoost, compared with "always attack".

Run: docker compose run --rm spark python src/train.py
Unseen day (T9): add --test-day 03-11, and --no-fingerprints for the ablation

Default split: the earliest 70% of each attack type trains, the latest 30% tests. A random
split would put near-identical flows on both sides. One cut across the whole day would put
different attack types on each side, because the attacks were run one after another.
"""
import argparse
import datetime
import json
import os
import re
import sys
from importlib.metadata import version

from pyspark.ml import Pipeline
from pyspark.ml.classification import (DecisionTreeClassifier, LogisticRegression,
                                       RandomForestClassifier)
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.sql import SparkSession, Window, functions as F

# Identifiers and labels. Inbound may track the label closely (docs/architecture.md).
NOT_FEATURES = {"flow_id", "source_ip", "destination_ip", "timestamp", "simillarhttp", "inbound",
                "label", "attack", "is_attack", "day"}
PORTS = {"source_port", "destination_port"}
# TCP window and header sizes come from the sender's software, so they may identify the attack
# tool instead of the attack. The ablation leaves them out.
FINGERPRINTS = {"init_win_bytes_forward", "init_win_bytes_backward", "min_seg_size_forward"}


def split_by_time(df, train_share):
    df = df.withColumn("_time", F.to_timestamp("timestamp"))
    bad = df.where("_time IS NULL").count()
    if bad:
        raise SystemExit(f"{bad} rows have an unreadable timestamp; fix this before splitting")
    # percent_rank gives equal timestamps equal ranks, so ties never straddle the cut.
    rank = F.percent_rank().over(Window.partitionBy("attack").orderBy("_time"))
    df = df.withColumn("_rank", rank)
    parts = df.where(F.col("_rank") < train_share), df.where(F.col("_rank") >= train_share)
    return [p.drop("_time", "_rank") for p in parts]


def add_weights(train):
    """Give both classes equal total weight, since benign flows are few."""
    n = {r["is_attack"]: r["count"] for r in train.groupBy("is_attack").count().collect()}
    if set(n) != {0, 1}:
        raise SystemExit(f"Training needs both classes, got {n}")
    total = n[0] + n[1]
    weight = F.when(F.col("is_attack") == 1, total / (2 * n[1])).otherwise(total / (2 * n[0]))
    return train.withColumn("weight", weight), n


def ratio(a, b):
    return round(a / b, 4) if b else None


def score(tp, fp, tn, fn):
    p, r = ratio(tp, tp + fp), ratio(tp, tp + fn)
    return {"tp": tp, "fp": fp, "tn": tn, "fn": fn,
            "attack_precision": p, "attack_recall": r, "attack_f1": ratio(2 * tp, 2 * tp + fp + fn),
            "benign_recall": ratio(tn, tn + fp), "false_positive_rate": ratio(fp, tn + fp)}


def evaluate(predicted):
    rows = (predicted.groupBy("attack", "is_attack")
            .agg(F.count("*").alias("n"), F.sum("prediction").cast("long").alias("flagged"))
            .collect())
    attack = [r for r in rows if r["is_attack"] == 1]
    benign = [r for r in rows if r["is_attack"] == 0]
    tp, fp = sum(r["flagged"] for r in attack), sum(r["flagged"] for r in benign)
    result = score(tp, fp, sum(r["n"] for r in benign) - fp, sum(r["n"] for r in attack) - tp)
    result["test_rows_by_attack"] = {r["attack"]: r["n"]
                                     for r in sorted(attack, key=lambda r: r["attack"])}
    result["recall_by_attack"] = {r["attack"]: ratio(r["flagged"], r["n"])
                                  for r in sorted(attack, key=lambda r: r["attack"])}
    return result


def feature_key(features):
    return F.xxhash64(*[F.coalesce(F.col(c).cast("string"), F.lit("null")) for c in features])


def seen_in_training(train, test, features):
    """Share of test rows whose feature values also occur, exactly, in a training row."""
    key = feature_key(features)
    seen = train.select(key.alias("_key")).distinct().withColumn("_seen", F.lit(1))
    rows = (test.select("is_attack", key.alias("_key")).join(seen, "_key", "left")
            .groupBy("is_attack").agg(F.count("*").alias("n"), F.count("_seen").alias("seen"))
            .collect())
    return {"attack" if r["is_attack"] else "benign": ratio(r["seen"], r["n"]) for r in rows}


def top_features(model, features, k=15):
    """Random Forest importances, largest first. They sum to 1 over all features."""
    pairs = sorted(zip(features, model.stages[-1].featureImportances.toArray()),
                   key=lambda p: -p[1])
    return {name: round(float(v), 4) for name, v in pairs[:k]}


def xgboost_classifier(seed):
    """Library defaults except the seed. The class weights are the same as for the other models."""
    from xgboost.spark import SparkXGBClassifier  # here, so that scripts importing this file skip it
    return SparkXGBClassifier(features_col="features", label_col="is_attack", weight_col="weight",
                              random_state=seed)


def classifiers(seed):
    """The models with their fixed settings, shared by every experiment."""
    common = {"featuresCol": "features", "labelCol": "is_attack", "weightCol": "weight"}
    return {
        # One threshold on the smallest packet, learned here: how far does the easiest rule get?
        "packet_size_rule": DecisionTreeClassifier(maxDepth=1, seed=seed, **common),
        "logistic_regression": LogisticRegression(maxIter=100, **common),
        "random_forest": RandomForestClassifier(numTrees=50, maxDepth=10, seed=seed, **common),
        "xgboost": xgboost_classifier(seed),
    }


def pipeline(cols, classifier):
    """One pipeline holds cleaning and model, so streaming cannot prepare data differently."""
    filled = [f"{c}_filled" for c in cols]
    return Pipeline(stages=[Imputer(strategy="median", inputCols=cols, outputCols=filled),
                            VectorAssembler(inputCols=filled, outputCol="features"), classifier])


def tree_rule(tree, features):
    """A small decision tree as text, with column names instead of feature numbers."""
    text = re.sub(r"feature (\d+)", lambda m: features[int(m[1])], tree.toDebugString)
    return [line.strip() for line in text.splitlines()[1:] if line.strip()]


def show(name, r):
    print(f"\n{name}\n                 predicted attack  predicted benign"
          f"\n  actual attack  {r['tp']:>16,}  {r['fn']:>16,}"
          f"\n  actual benign  {r['fp']:>16,}  {r['tn']:>16,}")
    print("  " + " | ".join(f"{k} {r[k]}" for k in ("attack_precision", "attack_recall",
          "attack_f1", "benign_recall", "false_positive_rate")))
    if "recall_by_attack" in r:
        print("  recall by attack: " + ", ".join(f"{a} {v} (of {r['test_rows_by_attack'][a]:,})"
                                                  for a, v in r["recall_by_attack"].items()))
    if "rule" in r:
        print("  rule: " + " / ".join(r["rule"]))
    if "top_features" in r:
        print("  top features: " + ", ".join(f"{f} {v}" for f, v in r["top_features"].items()))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--day", default="01-12")
    ap.add_argument("--test-day", help="train on all of --day and test on all of this day")
    ap.add_argument("--train-share", type=float, default=0.7)
    ap.add_argument("--ports", action="store_true", help="also use source and destination port")
    ap.add_argument("--no-fingerprints", action="store_true",
                    help="leave out " + ", ".join(sorted(FINGERPRINTS)))
    ap.add_argument("--models", default="data/models")
    ap.add_argument("--results", default="docs/results")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--driver-memory", default="4g")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("train").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "16")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    df = spark.read.parquet(os.path.join(args.data, f"day={args.day}"))
    if args.test_day:
        train, test = df, spark.read.parquet(os.path.join(args.data, f"day={args.test_day}"))
    else:
        train, test = split_by_time(df, args.train_share)

    skip = NOT_FEATURES if args.ports else NOT_FEATURES | PORTS
    if args.no_fingerprints:
        skip = skip | FINGERPRINTS
    names = [c for c in df.columns if c not in skip and c in test.columns]
    filled = train.agg(*[F.count(c).alias(c) for c in names]).first()
    features = [c for c in names if filled[c]]  # a column with no values has no median
    train, n_train = add_weights(train.select(*features, "attack", "is_attack"))
    train.cache()

    # The test rows are saved so that the live demo replays flows the model never saw.
    run = (f"{args.day}_to_{args.test_day}" if args.test_day else args.day) \
        + ("_ports" if args.ports else "") + ("_no_fingerprints" if args.no_fingerprints else "")
    test_path = os.path.join(args.models, run, "test")
    test.write.mode("overwrite").parquet(test_path)
    test = spark.read.parquet(test_path).cache()

    attacks = test.where("is_attack = 1").count()
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "seed": args.seed, "xgboost_version": version("xgboost-cpu"),
              "train_attack": n_train[1], "train_benign": n_train[0],
              "features": features,
              "test_rows_seen_in_training": seen_in_training(train, test, features),
              "results": {"always_attack": score(attacks, test.count() - attacks, 0, 0)}}
    print(f"\nTrain: {n_train[1]:,} attack, {n_train[0]:,} benign | {len(features)} features")
    print(f"Test rows with an exact feature match in training: {report['test_rows_seen_in_training']}")
    show("always_attack", report["results"]["always_attack"])

    for name, classifier in classifiers(args.seed).items():
        cols = ["min_packet_length"] if name == "packet_size_rule" else features
        if not set(cols) <= set(features):
            continue  # the made-up test rows have no such column
        model = pipeline(cols, classifier).fit(train)
        model.write().overwrite().save(os.path.join(args.models, run, name))
        report["results"][name] = evaluate(model.transform(test))
        if name == "packet_size_rule":
            report["results"][name]["rule"] = tree_rule(model.stages[-1], cols)
        if name == "random_forest":
            report["results"][name]["top_features"] = top_features(model, features)
        show(name, report["results"][name])

    os.makedirs(args.results, exist_ok=True)
    path = os.path.join(args.results, f"{run}.json")
    with open(path, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(f"\nAttacks were downsampled, so precision and F1 depend on the sample. Saved {path}")
    spark.stop()


if __name__ == "__main__":
    main()
