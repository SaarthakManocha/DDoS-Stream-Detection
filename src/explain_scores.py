"""Ask why the same-day scores are so high. Run after train.py (without --ports).

Run: docker compose run --rm spark python src/explain_scores.py [--part scores|attacks]

scores: 1. Scores the saved models only on test flows whose feature values never occur in training.
        2. Trains decision trees of depth 1 and 2. If one or two thresholds do nearly as well as a
           full model, the classes are easy to separate in this dataset, whatever the model.
attacks: Trains one small tree per hard attack type against benign flows only, to show what separates
        Syn, UDPLag and WebDDoS. Then compares both days: the initial TCP window (a possible
        fingerprint of the attack tool) and UDPLag's protocols, both within the prepared sample.

Like train.py, all trees learn from the earliest 70% of each type and are tested on the latest 30%.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import DecisionTreeClassifier
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.sql import SparkSession, functions as F

from train import add_weights, evaluate, feature_key, ratio, show, split_by_time, tree_rule

HARD_ATTACKS = {"syn": 2, "udplag": 2, "webddos": 3}  # attack type: tree depth
PROTOCOLS = {6: "tcp", 17: "udp"}


def small_tree(train, test, features, depth, seed):
    train, _ = add_weights(train)
    filled = [f"{c}_filled" for c in features]
    model = Pipeline(stages=[
        Imputer(strategy="median", inputCols=features, outputCols=filled),
        VectorAssembler(inputCols=filled, outputCol="features"),
        DecisionTreeClassifier(maxDepth=depth, seed=seed, featuresCol="features",
                               labelCol="is_attack", weightCol="weight")]).fit(train)
    result = evaluate(model.transform(test))
    result["rule"] = tree_rule(model.stages[-1], features)
    return result


def explain_scores(train, test, features, args):
    key = feature_key(features)
    unseen = test.withColumn("_key", key).join(
        train.select(key.alias("_key")).distinct(), "_key", "left_anti").drop("_key").cache()
    attacks = train.where("is_attack = 1")
    report = {"attack_rows_in_train": attacks.count(),
              "distinct_attack_rows_in_train": attacks.select(key).distinct().count(),
              "unseen_rows_only": {}, "simple_rules": {}}
    print(f"\nTraining attack flows: {report['attack_rows_in_train']:,}, "
          f"distinct: {report['distinct_attack_rows_in_train']:,}")
    for name in ("logistic_regression", "random_forest"):
        model = PipelineModel.load(os.path.join(args.models, args.day, name))
        report["unseen_rows_only"][name] = evaluate(model.transform(unseen))
        show(f"{name}, unseen test flows only", report["unseen_rows_only"][name])
    for depth in (1, 2):
        report["simple_rules"][f"depth_{depth}"] = small_tree(train, test, features, depth, args.seed)
        show(f"decision tree, depth {depth}", report["simple_rules"][f"depth_{depth}"])
    return report


def explain_attacks(train, test, features, args, days):
    report = {"one_attack_against_benign": {}, "median_init_win_bytes_forward": {},
              "udplag_protocol_share": {}}
    for attack, depth in HARD_ATTACKS.items():
        pair = F.col("attack").isin(attack, "benign")
        result = small_tree(train.where(pair), test.where(pair), features, depth, args.seed)
        report["one_attack_against_benign"][attack] = {"depth": depth, **result}
        show(f"{attack} against benign, tree of depth {depth}", result)
    for day, df in days.items():
        rows = (df.where(F.col("attack").isin("syn", "benign")).groupBy("attack")
                .agg(F.expr("percentile(init_win_bytes_forward, 0.5)").alias("m")).collect())
        report["median_init_win_bytes_forward"][day] = {r["attack"]: r["m"] for r in rows}
        rows = df.where("attack = 'udplag'").groupBy("protocol").count().collect()
        total = sum(r["count"] for r in rows)
        report["udplag_protocol_share"][day] = {
            PROTOCOLS.get(int(r["protocol"]), str(int(r["protocol"]))): ratio(r["count"], total)
            for r in sorted(rows, key=lambda r: -r["count"])}
        print(f"\n{day}  median initial forward window {report['median_init_win_bytes_forward'][day]}"
              f"  UDPLag protocols {report['udplag_protocol_share'][day]}")
    return report


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--part", choices=("scores", "attacks"), help="default: both")
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--day", default="01-12")
    ap.add_argument("--other-day", default="03-11", help="only compared, never trained on")
    ap.add_argument("--train-share", type=float, default=0.7)
    ap.add_argument("--models", default="data/models")
    ap.add_argument("--results", default="docs/results")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--driver-memory", default="4g")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("explain").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "16").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    with open(os.path.join(args.results, f"{args.day}.json")) as f:
        features = json.load(f)["features"]
    days = {d: spark.read.parquet(os.path.join(args.data, f"day={d}"))
            for d in (args.day, args.other_day)}
    df = days[args.day]
    if args.part == "attacks":
        df = df.where(F.col("attack").isin("benign", *HARD_ATTACKS))  # the split is per attack type
    train, test = [p.select(*features, "attack", "is_attack").cache()
                   for p in split_by_time(df, args.train_share)]

    def save(name, report):
        report = {"command": "python " + " ".join(sys.argv),
                  "date": datetime.date.today().isoformat(), "seed": args.seed, **report}
        path = os.path.join(args.results, f"{args.day}_{name}.json")
        with open(path, "w") as f:
            json.dump(report, f, indent=2)
            f.write("\n")
        print(f"\nSaved {path}")

    if args.part != "attacks":
        save("explained", explain_scores(train, test, features, args))
    if args.part != "scores":
        save("explained_attacks", explain_attacks(train, test, features, args, days))
    spark.stop()


if __name__ == "__main__":
    main()
