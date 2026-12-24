"""Train the same model several times on the same data. Do the counts move from run to run?

Run: docker compose run --rm spark python src/check_repeat.py
Same rows, features, settings and seed each time, so any change is noise, not a better model.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.sql import SparkSession

from train import add_weights, evaluate, split_by_time, xgboost_classifier


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--results", default="docs/results")
    ap.add_argument("--repeats", type=int, default=4)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("check_repeat").master("local[*]")
             .config("spark.driver.memory", "4g").config("spark.sql.shuffle.partitions", "16")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    day1, day2 = [spark.read.parquet(os.path.join(args.data, f"day={d}")) for d in ("01-12", "03-11")]

    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "seed": args.seed, "runs": {}}
    for split in ("01-12", "01-12_to_03-11"):
        with open(f"docs/results/{split}.json") as f:
            features = json.load(f)["features"]
        filled = [f"{c}_filled" for c in features]
        models = {"logistic_regression": LogisticRegression(maxIter=100, featuresCol="features",
                                                            labelCol="is_attack", weightCol="weight"),
                  "xgboost": xgboost_classifier(args.seed)}
        for i in range(args.repeats):
            train, test = split_by_time(day1, 0.7) if split == "01-12" else (day1, day2)
            train, _ = add_weights(train.select(*features, "attack", "is_attack"))
            train.cache()  # emptied after each repeat, so every repeat splits the rows again
            for name, classifier in models.items():
                model = Pipeline(stages=[
                    Imputer(strategy="median", inputCols=features, outputCols=filled),
                    VectorAssembler(inputCols=filled, outputCol="features"), classifier]).fit(train)
                r = evaluate(model.transform(test))
                counts = {"false_alarms": r["fp"], "missed_attacks": r["fn"]}
                report["runs"].setdefault(split, {}).setdefault(name, []).append(counts)
                print(split, i + 1, name, counts, flush=True)
            train.unpersist(blocking=True)

    path = os.path.join(args.results, "repeat_check.json")
    with open(path, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(f"Saved {path}")
    spark.stop()


if __name__ == "__main__":
    main()
