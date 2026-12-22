"""Ask why the same-day scores are so high. Run after train.py (without --ports).

Run: docker compose run --rm spark python src/explain_scores.py

1. Repeats: scores the saved models only on test flows whose feature values never occur in training.
2. Simple rules: trains decision trees of depth 1 and 2. If one or two thresholds do nearly as well
   as a full model, the classes are easy to separate in this dataset, whatever the model.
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

from train import add_weights, evaluate, feature_key, show, split_by_time


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--day", default="01-12")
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
    train, test = split_by_time(spark.read.parquet(os.path.join(args.data, f"day={args.day}")),
                                args.train_share)
    train, _ = add_weights(train.select(*features, "attack", "is_attack"))
    train, test = train.cache(), test.select(*features, "attack", "is_attack").cache()

    key = feature_key(features)
    unseen = test.withColumn("_key", key).join(
        train.select(key.alias("_key")).distinct(), "_key", "left_anti").drop("_key").cache()
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "seed": args.seed, "distinct_attack_rows_in_train":
              train.where("is_attack = 1").select(key).distinct().count(),
              "attack_rows_in_train": train.where("is_attack = 1").count(),
              "unseen_rows_only": {}, "simple_rules": {}}
    print(f"\nTraining attack flows: {report['attack_rows_in_train']:,}, "
          f"distinct: {report['distinct_attack_rows_in_train']:,}")

    for name in ("logistic_regression", "random_forest"):
        model = PipelineModel.load(os.path.join(args.models, args.day, name))
        report["unseen_rows_only"][name] = evaluate(model.transform(unseen))
        show(f"{name}, unseen test flows only", report["unseen_rows_only"][name])

    filled = [f"{c}_filled" for c in features]
    for depth in (1, 2):
        model = Pipeline(stages=[
            Imputer(strategy="median", inputCols=features, outputCols=filled),
            VectorAssembler(inputCols=filled, outputCol="features"),
            DecisionTreeClassifier(maxDepth=depth, seed=args.seed, featuresCol="features",
                                   labelCol="is_attack", weightCol="weight")]).fit(train)
        rule = model.stages[-1].toDebugString
        for i in reversed(range(len(features))):  # reversed, so "feature 1" cannot match "feature 12"
            rule = rule.replace(f"feature {i} ", f"{features[i]} ")
        result = evaluate(model.transform(test))
        result["rule"] = [line.strip() for line in rule.splitlines()[1:] if line.strip()]
        report["simple_rules"][f"depth_{depth}"] = result
        show(f"decision tree, depth {depth}", result)
        print("  " + "\n  ".join(result["rule"]))

    path = os.path.join(args.results, f"{args.day}_explained.json")
    with open(path, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(f"\nSaved {path}")
    spark.stop()


if __name__ == "__main__":
    main()
