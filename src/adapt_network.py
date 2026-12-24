"""T13: does adding one day of the other network to training help on its other days?

Run after new_network.py and check_reversed.py:
docker compose run --rm spark python src/adapt_network.py

before   trained on 01-12 only: the saved T12 models
after    trained on 01-12 plus 20-02, each dataset and class with equal total weight
control  trained on 20-02 only: does our own data add anything?

Test set N is made of two days: benign flows of 22-02 with the HOIC and LOIC-UDP flows of 21-02, because
the benign labels of 21-02 are wrong. The second test set is 03-11. Everything is repeated without the
window and segment-size columns, which may identify the attack tool instead of the attack.
Same features, settings and seed for every model. Nothing is tuned.
"""
import argparse
import datetime
import json
import os
import sys
from importlib.metadata import version

from pyspark.sql import SparkSession, functions as F

from check_labels import BWD, FWD, linked
from cutoffs import MODELS, diagnose, scored
from new_network import DUPLICATE, RATES, results
from train import (FINGERPRINTS, NOT_FEATURES, PORTS, classifiers, pipeline, ratio, score, show)

EMPTY = f"{FWD} = 0 AND {BWD} = 0 AND total_fwd_packets = 2 AND total_backward_packets = 0"


def equal_weights(df):
    """Give every dataset and class the same total weight. The average weight stays 1."""
    counts = {(r["dataset"], r["is_attack"]): r["count"]
              for r in df.groupBy("dataset", "is_attack").count().collect()}
    if len(counts) != 2 * len({d for d, _ in counts}):
        raise SystemExit(f"Every dataset needs both classes, got {counts}")
    total, weight = sum(counts.values()), F.lit(None)
    for (dataset, label), n in counts.items():
        weight = F.when((F.col("dataset") == dataset) & (F.col("is_attack") == label),
                        total / (len(counts) * n)).otherwise(weight)
    return df.withColumn("weight", weight.cast("double")), {f"{d} {'attack' if a else 'benign'}": n
                                                            for (d, a), n in sorted(counts.items())}


def with_groups(df):
    """Split benign and HOIC flows into empty ones (two packets, one way, no data) and the rest.
    Empty benign flows with window 278 or 279, common on 22-02, are a group of their own."""
    benign = F.col("attack") == "benign"
    window = F.col("init_win_bytes_forward").isin(278, 279)
    return df.withColumn("attack", F.when(benign & F.expr(EMPTY) & window, "benign_empty_window_278_279")
                         .when(benign & F.expr(EMPTY), "benign_empty_other_window")
                         .when(benign, "benign_not_empty")
                         .when((F.col("attack") == "hoic") & F.expr(EMPTY), "hoic_empty")
                         .when(F.col("attack") == "hoic", "hoic_not_empty")
                         .otherwise(F.col("attack")))


def report_model(rows, name):
    out = results(rows, name)
    benign = rows[rows["is_attack"] == 0]
    out["benign_groups"] = {g: {"flows": len(x), "false_alarms": int(x[f"{name}_says"].sum()),
                                "false_positive_rate": ratio(int(x[f"{name}_says"].sum()), len(x))}
                            for g, x in benign.groupby("attack")}
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ours", default="data/processed")
    ap.add_argument("--theirs", default="data/processed_ids2018")
    ap.add_argument("--before-models", default="data/models/new_network")
    ap.add_argument("--models", default="data/models/adapt_network")
    ap.add_argument("--report", default="docs/results/adapt_network.json")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--driver-memory", default="4g")
    ap.add_argument("--reuse-models", action="store_true",
                    help="load models an earlier run of this script saved, instead of training them again")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("adapt_network").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "16")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    def read(folder, day):
        return spark.read.parquet(os.path.join(folder, f"day={day}"))

    ours, day20 = read(args.ours, "01-12"), read(args.theirs, "20-02")
    attack = day20.where("is_attack = 1")
    ends = [[r[0] for r in attack.select(c).distinct().collect()] for c in ("source_ip", "destination_ip")]
    benign = day20.where("is_attack = 0")
    reversed_flows = linked(benign, *ends)
    n_reversed = reversed_flows.count()
    # Both ends must match one of the lists; a missing address never does, so keep those rows.
    a, b = F.col("source_ip"), F.col("destination_ip")
    is_linked = (a.isin(ends[0]) & b.isin(ends[1])) | (a.isin(ends[1]) & b.isin(ends[0]))
    kept = benign.where(~F.coalesce(is_linked, F.lit(False)))
    if benign.count() - kept.count() != n_reversed:
        raise SystemExit("Taking out the linked flows removed the wrong number of rows")

    all_features = [c for c in ours.columns if c not in NOT_FEATURES | PORTS | {DUPLICATE}]
    cols = [*all_features, "attack", "is_attack"]
    ours = ours.select(*cols).withColumn("dataset", F.lit("01-12"))
    theirs = kept.select(*cols).unionByName(attack.select(*cols)).withColumn("dataset", F.lit("20-02"))
    test_n = (read(args.theirs, "22-02").where("attack = 'benign'").select(*cols).unionByName(
        read(args.theirs, "21-02").where("attack IN ('hoic', 'loicudp')").select(*cols)))
    tests = {"N": with_groups(test_n), "03-11": with_groups(read(args.ours, "03-11").select(*cols))}
    training = {"before": ours, "after": ours.unionByName(theirs), "control": theirs}

    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "seed": args.seed, "xgboost_version": version("xgboost-cpu"),
              "test_sets": {"N": "benign of 22-02 with HOIC and LOIC-UDP of 21-02", "03-11": "all of 03-11"},
              "linked_flows_taken_out_of_20-02": n_reversed, "variants": {}}
    for variant, left_out in (("all_features", set()), ("no_window_or_segment_size", FINGERPRINTS)):
        features = [c for c in all_features if c not in left_out]
        report["variants"][variant] = {"features": len(features), "training": {}, "tests": {t: {} for t in tests}}
        out = report["variants"][variant]
        for when, df in training.items():
            folder = os.path.join(args.models, variant, when)
            if when == "before" and variant == "all_features":
                folder = args.before_models  # exactly the models of T12
            else:
                # Weights are the same as in train.py when there is only one dataset.
                train, counts = equal_weights(df)
                out["training"][when] = counts
                # Only complete models: a half-saved one fails to load, it cannot give wrong scores.
                missing = [n for n in MODELS if not (args.reuse_models and os.path.exists(
                    os.path.join(folder, n, "metadata", "_SUCCESS")) and os.path.isdir(os.path.join(folder, n, "stages")))]
                out.setdefault("models_reused", {})[when] = [n for n in MODELS if n not in missing]
                train = train.select(*features, "is_attack", "weight").cache()
                for name in missing:
                    model = pipeline(features, classifiers(args.seed)[name]).fit(train)
                    model.write().overwrite().save(os.path.join(folder, name))
                    print(f"trained {variant} {when} {name}", flush=True)
                train.unpersist(blocking=True)
            for test_name, test in tests.items():
                rows = scored(folder, test.select(*features, "attack", "is_attack"), MODELS, ["attack"])
                attacks = int(rows["is_attack"].sum())
                out["tests"][test_name]["always_attack"] = score(attacks, len(rows) - attacks, 0, 0)
                print(f"\n===== {variant} | {when} | test {test_name} =====")
                result = {"at_0.5": {}, "diagnosis_cut_offs_read_off_this_test_set": {}}
                for name in MODELS:
                    result["at_0.5"][name] = report_model(rows, name)
                    d = result["diagnosis_cut_offs_read_off_this_test_set"][name] = diagnose(rows, name, RATES)
                    show(name, result["at_0.5"][name])
                    print(f"  false alarms by group: {result['at_0.5'][name]['benign_groups']}"
                          f"\n  diagnosis only: AUC {d['auc']} | " + " | ".join(
                              f"FPR <= {r}: recall {v['attack_recall']}"
                              for r, v in d["at_fpr_of_at_most"].items()), flush=True)
                out["tests"][test_name][when] = result

    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(f"\nPrecision and F1 depend on the sampling. Saved {args.report}")
    spark.stop()


if __name__ == "__main__":
    main()
