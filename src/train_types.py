"""T21, step 1: a second Random Forest that names the attack type, and the cut-off below which a flow counts as "unknown".

Run: docker compose run --rm spark python src/train_types.py

Uses day 01-12 only; it never opens 03-11. The model learns from the earliest 70% of each attack type (benign flows are left out),
with the paper's 20 features, median and scaling from those same rows, 50 trees, depth 10, seed 42 and no weights: the types
have about 100,000 rows each, except WebDDoS with 439. The cut-off is the 5th percentile of the highest type probability on
the correctly named attack flows of the latest 30%. This model, not one trained again on all rows, is used later, because the cut-off belongs to it.
"""
import argparse
import datetime
import json
import os
import sys

import numpy as np
from pyspark.ml import PipelineModel
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from paper_models import FEATURES, preparation
from train import split_by_time

DETECTOR = "data/models/paper/unseen_day/random_forest"
MADE_BY_MODELS = ["unscaled", "features", "rawPrediction", "probability", "prediction", *[f"{c}_filled" for c in FEATURES]]


def spark_session(name, memory="4g"):
    spark = (SparkSession.builder.appName(name).master("local[*]").config("spark.driver.memory", memory)
             .config("spark.sql.shuffle.partitions", "16").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def add_types(df, model):
    """Adds type_index and type_probability. The columns of the model are dropped, so that another one can follow or come before."""
    return (model.transform(df).withColumn("type_index", F.col("prediction").cast("int"))
            .withColumn("type_probability", F.array_max(vector_to_array("probability"))).drop(*MADE_BY_MODELS))


def add_scores(df, detector, type_model):
    """Both models on the same rows, in the batch and on the stream: attack_probability, type_index, type_probability."""
    scored = detector.transform(df).withColumn("attack_probability", vector_to_array("probability")[1]).drop(*MADE_BY_MODELS)
    return add_types(scored, type_model)


def load(folder):
    """The type model with its names and cut-off."""
    with open(os.path.join(folder, "types.json")) as f:
        info = json.load(f)
    return PipelineModel.load(os.path.join(folder, "type_model")), info["types"], info["cutoff"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--train-share", type=float, default=0.7)
    ap.add_argument("--out", default="data/models/response")
    ap.add_argument("--report", default="docs/results/attack_types.json")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    spark = spark_session("train_types")
    attacks = spark.read.parquet(os.path.join(args.data, "day=01-12")).where("is_attack = 1")
    train, test = [p.select(*FEATURES, "attack") for p in split_by_time(attacks, args.train_share)]
    types = sorted(r["attack"] for r in train.select("attack").distinct().collect())
    number = F.create_map(*[x for i, t in enumerate(types) for x in (F.lit(t), F.lit(float(i)))])
    train = train.withColumn("type_number", number[F.col("attack")]).cache()
    prepare = preparation(FEATURES).fit(train)
    forest = RandomForestClassifier(numTrees=50, maxDepth=10, seed=args.seed, featuresCol="features", labelCol="type_number")
    model = PipelineModel([*prepare.stages, forest.fit(prepare.transform(train))])
    path = os.path.join(args.out, "type_model")
    model.write().overwrite().save(path)

    found = add_types(test, PipelineModel.load(path)).select("attack", "type_index", "type_probability").toPandas()
    found["named"] = [types[i] for i in found["type_index"]]
    right = found["named"] == found["attack"]
    cutoff = float(np.percentile(found.loc[right, "type_probability"], 5))
    by_type = {}
    for t, rows in found.groupby("attack"):
        below = rows["type_probability"] < cutoff
        by_type[t] = {"flows": len(rows), "named_correctly": round(float((rows["named"] == t).mean()), 4),
                      "called_unknown": round(float(below.mean()), 4),
                      "names_given": {k: int(v) for k, v in rows["named"].value_counts().items()}}
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "seed": args.seed,
              "types": types, "cutoff": cutoff, "train_flows": train.count(), "test_flows": len(found),
              "named_correctly": round(float(right.mean()), 4), "test_on_last_30_percent": by_type}
    spark.stop()
    with open(os.path.join(args.out, "types.json"), "w") as f:
        json.dump({"types": types, "cutoff": cutoff}, f)
    with open(args.report, "w") as f:
        json.dump(report, f, indent=1)
        f.write("\n")
    print(json.dumps(report, indent=1))


if __name__ == "__main__":
    main()
