"""Ask why Random Forest raises more false alarms on the unseen day. Run after the T9 training.

Run: docker compose run --rm spark python src/explain_false_alarms.py

Takes the benign 03-11 flows that the saved Random Forest calls attacks and reports what they look
like, how sure the model was, how many Logistic Regression also gets wrong, and whether flows of the
same shape occur in the 01-12 training data. A shape is the six columns in SHAPE. Benign training
flows are complete; attack training flows are a sample, so "never as an attack" is not certain.
Nothing is trained or tuned here, and there is no randomness, so no seed.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType

# pyspark.ml.functions.vector_to_array would do this, but importing it needs pandas.
attack_score = F.udf(lambda v: float(v[1]), DoubleType())

SHAPE = ["protocol", "min_packet_length", "total_fwd_packets", "total_backward_packets",
         "ack_flag_count", "init_win_bytes_forward"]
TYPICAL = ["total_fwd_packets", "total_backward_packets", "flow_duration",
           "total_length_of_fwd_packets", "total_length_of_bwd_packets"]
TCP = 6


def predict(folder, name, df):
    """Add one model's prediction and attack score, without its working columns."""
    scored = PipelineModel.load(os.path.join(folder, name)).transform(df)
    return scored.select(*df.columns, F.col("prediction").alias(f"{name}_says"),
                         attack_score("probability").alias(f"{name}_score"))


def known_shapes(train):
    """Per shape, how many benign and how many attack flows have it in the training data."""
    return train.groupBy(*SHAPE).agg(
        F.sum((F.col("is_attack") == 0).cast("int")).alias("train_benign"),
        F.sum("is_attack").alias("train_attack"))


def add_known(df, shapes):
    return df.join(shapes, SHAPE, "left").fillna(0, ["train_benign", "train_attack"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--day", default="01-12")
    ap.add_argument("--test-day", default="03-11")
    ap.add_argument("--models", default="data/models")
    ap.add_argument("--results", default="docs/results")
    ap.add_argument("--top", type=int, default=6)
    ap.add_argument("--driver-memory", default="2g")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("false_alarms").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    run = f"{args.day}_to_{args.test_day}"
    folder = os.path.join(args.models, run)
    benign = spark.read.parquet(os.path.join(folder, "test")).where("is_attack = 0")
    for name in ("random_forest", "logistic_regression"):
        benign = predict(folder, name, benign)
    shapes = known_shapes(spark.read.parquet(os.path.join(args.data, f"day={args.day}")))
    benign = add_known(benign.select(*dict.fromkeys(SHAPE + TYPICAL), "random_forest_says",
                                     "random_forest_score", "logistic_regression_says"),
                       shapes).cache()

    alarms = benign.where("random_forest_says = 1")
    total = alarms.count()
    if not total:
        raise SystemExit("Random Forest raised no false alarms; nothing to explain")
    middle = alarms.agg(*[F.expr(f"percentile({c}, 0.5)").alias(c)
                          for c in TYPICAL + ["random_forest_score"]]).first().asDict()
    score = round(middle.pop("random_forest_score"), 4)
    common = [r.asDict() for r in alarms.groupBy(*SHAPE, "train_benign", "train_attack").count()
              .orderBy(F.desc("count"), *SHAPE).limit(args.top).collect()]
    new = {("false_alarms" if r["random_forest_says"] else "correct"): round(r["share"], 4)
           for r in benign.groupBy("random_forest_says")
           .agg(F.avg((F.col("train_benign") == 0).cast("int")).alias("share")).collect()}

    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "benign_test_flows": benign.count(), "random_forest_false_alarms": total,
              "tcp": alarms.where(F.col("protocol") == TCP).count(),
              "also_wrong_in_logistic_regression": alarms.where("logistic_regression_says = 1").count(),
              "median_score": score, "median_false_alarm": middle,
              "shape_columns": SHAPE, "most_common_shapes": common,
              "false_alarms_in_most_common_shapes": sum(r["count"] for r in common),
              "share_with_a_shape_not_benign_in_training": new}

    print(f"\n{total:,} Random Forest false alarms in {report['benign_test_flows']:,} benign flows"
          f"\nTCP: {report['tcp']:,} | also wrong in Logistic Regression: "
          f"{report['also_wrong_in_logistic_regression']:,} | median score {score}"
          f"\nMedian of each column: {middle}"
          f"\n{len(common)} most common shapes: {report['false_alarms_in_most_common_shapes']:,} false alarms")
    for r in common:
        print("  " + ", ".join(f"{c} {r[c]:g}" for c in SHAPE)
              + f" | {r['count']} alarms | in training: {r['train_benign']:,} benign, "
                f"{r['train_attack']:,} attack")
    print(f"Share of benign test flows whose shape is never benign in training: {new}")
    path = os.path.join(args.results, f"{run}_false_alarms.json")
    with open(path, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(f"\nSaved {path}")
    spark.stop()


if __name__ == "__main__":
    main()
