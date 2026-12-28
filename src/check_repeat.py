"""Train the same model several times on the same data. Do the counts move from run to run?

Run: docker compose run --rm spark python src/check_repeat.py
     docker compose run --rm spark python src/check_repeat.py --paper --repeats 6
Same rows, features, settings and seed each time, so any change is noise, not a better model.
With --paper: only Logistic Regression in the paper's setup (T17, unseen day, 20 features), trained from local files. T22 needs to know how
far it moves without Hadoop. Own report and own model folder; T17's models stay as they are.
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


def paper(spark, args):
    import paper_models
    first, second = [spark.read.parquet(os.path.join(args.data, f"day={d}")) for d in ("01-12", "03-11")]
    runs = []
    for i in range(args.repeats):
        r = paper_models.run(first, second, paper_models.FEATURES, args.seed, f"data/models/repeat_paper/{i + 1}", only=["logistic_regression"])
        r = r["results"]["logistic_regression"]
        runs.append({"false_alarms": r["fp"], "missed_attacks": r["fn"], "iterations": r["iterations"]})
    pairs = [(r["false_alarms"], r["missed_attacks"]) for r in runs]
    return {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "seed": args.seed,
            "threads": spark.sparkContext.defaultParallelism, "train": "01-12", "test": "03-11", "runs": runs,
            "different_results": [{"false_alarms": a, "missed_attacks": b, "runs": pairs.count((a, b))} for a, b in sorted(set(pairs))]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--results", default="docs/results")
    ap.add_argument("--repeats", type=int, default=4)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--paper", action="store_true", help="Logistic Regression in the paper's setup only")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("check_repeat").master("local[*]")
             .config("spark.driver.memory", "4g").config("spark.sql.shuffle.partitions", "16")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    if args.paper:
        path = os.path.join(args.results, "repeat_check_paper.json")
        with open(path, "w") as f:
            json.dump(paper(spark, args), f, indent=2)
            f.write("\n")
        print(f"Saved {path}")
        return spark.stop()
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
