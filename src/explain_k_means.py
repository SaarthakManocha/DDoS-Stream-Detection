"""T20 diagnosis, written after the scores were seen: why does K-Means give another answer without Spark?

Run after src/prepare_comparison.py: docker compose run --rm spark python src/explain_k_means.py
On all training rows, K-Means runs from ten random starts (seeds 42 to 51) on each side, settings as in training_times.py.
If both sides reach the same few answers and only the start decides which, the difference is chance and not Spark.
Cost is the sum of squared distances to the nearest centre, the quantity K-Means tries to make small. No result is replaced.
"""
import argparse
import datetime
import json
import os
import sys

import numpy as np
import pandas as pd
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession

from paper_models import FEATURES, name_clusters
from training_times import confusion, models_without_spark


def judge(centres, x, y, weights, test, truth):
    """Name the clusters by the weighted training rows and score them, the same way for both sides."""
    def nearest(rows):
        return np.stack([((rows - c) ** 2).sum(axis=1) for c in centres])
    distance = nearest(x)
    label = distance.argmin(axis=0)
    named = name_clusters({c: {k: int(((label == c) & (y == k)).sum()) for k in (0, 1)} for c in (0, 1)}, weights)
    attack = [c for c, info in named.items() if info["name"] == "attack"]
    r = confusion(truth, np.isin(nearest(test).argmin(axis=0), attack))
    return {"cost": round(float(distance.min(axis=0).sum())), "rows_in_clusters": sorted(np.bincount(label, minlength=2).tolist()),
            "false_alarms": r["fp"], "missed_attacks": r["fn"], "accuracy": r["accuracy"], "balanced_accuracy": r["balanced_accuracy"]}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/with_without")
    ap.add_argument("--seeds", type=int, nargs="+", default=list(range(42, 52)))
    ap.add_argument("--report", default="docs/results/k_means_starts.json")
    args = ap.parse_args()
    tables = [pd.read_parquet(os.path.join(args.data, name)) for name in ("train_100", "test")]
    x, test = [np.ascontiguousarray(t[FEATURES].to_numpy()) for t in tables]
    y, truth = tables[0]["is_attack"].to_numpy(), tables[1]["is_attack"].to_numpy() == 1
    weights = {k: float(tables[0]["weight"].to_numpy()[y == k][0]) for k in (0, 1)}
    spark = (SparkSession.builder.appName("explain_k_means").master("local[8]").config("spark.driver.memory", "3g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    rows = (VectorAssembler(inputCols=FEATURES, outputCol="features")
            .transform(spark.read.parquet(os.path.join(args.data, "train_100"))).select("features").cache())
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "made_after_the_scores_were_seen": True, "runs": []}
    for seed in args.seeds:
        plain = models_without_spark(seed)["k_means"].fit(x).cluster_centers_
        with_spark = np.array(KMeans(k=2, seed=seed, featuresCol="features").fit(rows).clusterCenters())
        for side, centres in (("spark", with_spark), ("plain", plain)):
            report["runs"].append({"side": side, "seed": seed, **judge(centres, x, y, weights, test, truth)})
            print(report["runs"][-1], flush=True)
    spark.stop()
    with open(args.report, "w") as f:
        json.dump(report, f, indent=1)
        f.write("\n")


if __name__ == "__main__":
    main()
