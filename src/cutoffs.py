"""Compare the saved models at equal false positive rates, not only at the default 0.5 cut-off.

Run after both train.py runs: docker compose run --rm spark python src/cutoffs.py

A DIAGNOSIS, not an achievable score: every cut-off here is read off the test day itself.
Uses the saved models and their saved test rows. Nothing is trained and there is no randomness.
"""
import argparse
import datetime
import json
import os
import sys

import numpy as np
from pyspark.sql import SparkSession
from sklearn.metrics import roc_auc_score

from explain_false_alarms import predict

MODELS = ("logistic_regression", "random_forest", "xgboost")


def at_most(labels, scores, max_fpr):
    """The lowest cut-off (flag if score >= cut-off) whose false positive rate is at most max_fpr.

    Flows with equal scores are flagged together or not at all, since no cut-off can part them.
    """
    labels, scores = np.asarray(labels), np.asarray(scores)
    order = np.argsort(-scores, kind="stable")
    labels, scores = labels[order], scores[order]
    last = np.append(scores[1:] != scores[:-1], True)  # last flow of each group of equal scores
    caught, alarms = np.cumsum(labels)[last], np.cumsum(1 - labels)[last]
    benign, attacks = int((labels == 0).sum()), int(labels.sum())
    ok = np.flatnonzero(alarms / benign <= max_fpr)
    if not len(ok):  # even the highest score is shared by too many benign flows
        return {"cut_off": None, "false_alarms": 0, "missed_attacks": attacks, "attack_recall": 0.0}
    i = ok[-1]
    return {"cut_off": float(scores[last][i]), "false_alarms": int(alarms[i]),
            "missed_attacks": attacks - int(caught[i]), "attack_recall": round(caught[i] / attacks, 4)}


def diagnose(rows, name, rates):
    """rows: a pandas frame with is_attack and <name>_score."""
    labels, scores = rows["is_attack"].to_numpy(), rows[f"{name}_score"].to_numpy()
    return {"auc": round(float(roc_auc_score(labels, scores)), 6),
            "at_fpr_of_at_most": {str(r): at_most(labels, scores, r) for r in rates}}


def scored(folder, test, extra=()):
    """Every model's prediction and attack score for the test rows, as one pandas frame."""
    names = list(MODELS)
    keep = ["is_attack", *extra]
    for name in names:
        test = predict(folder, name, test)
    return test.select(*keep, *[f"{n}_says" for n in names],
                       *[f"{n}_score" for n in names]).toPandas()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--models", default="data/models")
    ap.add_argument("--runs", nargs="+", default=["01-12", "01-12_to_03-11"])
    # 0.0065 and 0.0206 are the rates of Logistic Regression and XGBoost at 0.5 on 03-11.
    ap.add_argument("--rates", nargs="+", type=float, default=[0.001, 0.0065, 0.0206])
    ap.add_argument("--results", default="docs/results")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("cutoffs").master("local[*]")
             .config("spark.driver.memory", "3g").config("spark.ui.enabled", "false")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "note": "Diagnosis only: the cut-offs were read off the test rows themselves.", "runs": {}}
    for run in args.runs:
        folder = os.path.join(args.models, run)
        rows = scored(folder, spark.read.parquet(os.path.join(folder, "test")))
        benign = rows[rows["is_attack"] == 0]
        wrong = {n: benign[f"{n}_says"] == 1 for n in MODELS}
        result = {"benign": len(benign), "attack": len(rows) - len(benign),
                  "false_alarms_at_0.5": {n: int(w.sum()) for n, w in wrong.items()},
                  "shared_false_alarms_at_0.5": {
                      f"{a} and {b}": int((wrong[a] & wrong[b]).sum())
                      for i, a in enumerate(MODELS) for b in MODELS[i + 1:]},
                  "models": {n: diagnose(rows, n, args.rates) for n in MODELS}}
        report["runs"][run] = result
        print(f"\n{run}: {result['attack']:,} attack, {result['benign']:,} benign"
              f"\n  false alarms at 0.5: {result['false_alarms_at_0.5']}"
              f"\n  shared: {result['shared_false_alarms_at_0.5']}")
        for n, m in result["models"].items():
            print(f"  {n}: AUC {m['auc']}")
            for r, v in m["at_fpr_of_at_most"].items():
                print(f"    FPR <= {r}: {v}")

    path = os.path.join(args.results, "cutoffs.json")
    with open(path, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(f"\nSaved {path}")
    spark.stop()


if __name__ == "__main__":
    main()
