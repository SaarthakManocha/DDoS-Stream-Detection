"""T20, step 1: the rows that both sides of "with and without Kafka and Spark" use.

Run: docker compose run --rm spark python src/prepare_comparison.py

Writes to data/with_without, all from the unseen-day setup of T17 (train on 01-12, test on 03-11, 20 features):
  sample/             20,000 raw 03-11 flows (seed 42), each with an ID of its own; the stream replays these
  batch.jsonl         the saved T17 models' predictions for the sample, made in one batch without Kafka
  train_10, _50, _100 scaled training rows: exact shares of each class, the small ones inside the larger ones
  test/               all scaled 03-11 rows
  sample_scaled/      the sample again, scaled, for the models trained without Spark
The scaling is the one saved with the T17 models, learned from all training rows, so 100% is exactly T17's input.
Class weights are computed again for each share.
"""
import argparse
import json
import os

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, Window, functions as F

from paper_models import FEATURES, MODELS
from train import add_weights

SHARES = [10, 50, 100]
FILES = 8  # one per thread, so that Spark reads 8 partitions


def nested_samples(df, shares, seed):
    """Exact shares of each class. Rows are ranked once, so 10% is part of 50% and 50% part of 100%."""
    ranked = df.withColumn("_random", F.rand(seed)).withColumn(
        "_rank", F.row_number().over(Window.partitionBy("is_attack").orderBy("_random"))).drop("_random").cache()
    sizes = {r["is_attack"]: r["count"] for r in ranked.groupBy("is_attack").count().collect()}
    for share in shares:
        wanted = F.when(F.col("is_attack") == 1, round(sizes[1] * share / 100)).otherwise(round(sizes[0] * share / 100))
        yield share, ranked.where(F.col("_rank") <= wanted).drop("_rank")


def pick(df, rows, seed):
    """Random rows with the IDs t20-0, t20-1, ... The data's own flow_id repeats and cannot tell flows apart."""
    chosen = df.orderBy(F.rand(seed)).limit(rows).withColumn("_random", F.monotonically_increasing_id())
    number = F.row_number().over(Window.orderBy("_random")) - 1
    return chosen.withColumn("replay_id", F.concat(F.lit("t20-"), number.cast("string"))).drop("_random")


def scaled_columns(prepared, *keep):
    """The scaled vector as 20 plain columns that pandas can read too."""
    values = vector_to_array("features")
    return prepared.select(*[values[i].alias(c) for i, c in enumerate(FEATURES)], *keep)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--models", default="data/models/paper/unseen_day")
    ap.add_argument("--out", default="data/with_without")
    ap.add_argument("--rows", type=int, default=20000)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    spark = (SparkSession.builder.appName("prepare_comparison").master("local[*]")
             .config("spark.driver.memory", "4g").config("spark.sql.shuffle.partitions", "16").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    first, second = [spark.read.parquet(os.path.join(args.data, f"day={d}")) for d in ("01-12", "03-11")]

    def save(df, name):
        path = os.path.join(args.out, name)
        df.repartition(FILES).write.mode("overwrite").parquet(path)
        counts = {r["is_attack"]: r["count"] for r in spark.read.parquet(path).groupBy("is_attack").count().collect()}
        print(f"{name}: {counts.get(1, 0):,} attack, {counts.get(0, 0):,} benign", flush=True)

    save(pick(second, args.rows, args.seed), "sample")
    sample = spark.read.parquet(os.path.join(args.out, "sample")).cache()

    models = {name: PipelineModel.load(os.path.join(args.models, name)) for name in MODELS}
    found = {}
    for name, model in models.items():
        for r in model.transform(sample).select("replay_id", "is_attack", "prediction").collect():
            found.setdefault(r["replay_id"], [r["is_attack"], {}])[1][name] = r["prediction"]
    with open(os.path.join(args.out, "batch.jsonl"), "w") as f:
        for flow, (truth, predictions) in found.items():
            print(json.dumps([flow, truth, predictions]), file=f)
    print(f"batch.jsonl: {len(found):,} flows, {len(models)} models", flush=True)

    # Imputer, assembler and scaler are the first three stages of every saved pipeline, and the same in all six.
    prepare = PipelineModel(models[MODELS[0]].stages[:3])
    save(scaled_columns(prepare.transform(second), "is_attack"), "test")
    save(scaled_columns(prepare.transform(sample), "is_attack", "replay_id"), "sample_scaled")
    train = scaled_columns(prepare.transform(first), "is_attack")
    for share, rows in nested_samples(train, SHARES, args.seed):
        save(add_weights(rows)[0], f"train_{share}")
    spark.stop()


if __name__ == "__main__":
    main()
