"""T20, step 2: train the paper's six models with Spark and without it, on the same rows and the same laptop.

Run with Kafka stopped and nothing else open, after src/prepare_comparison.py:
     docker compose run --rm spark python src/training_times.py

Three rounds. In each round every model is trained once on 10%, 50% and 100% of the training rows by each side. Only one side runs
at a time, and round 2 starts with the other side, so that a hot laptop does not slow only one of them.
  Reading time    files on the container's own disk, already in the memory of the operating system, to rows ready for training
  Training time   the call to fit(), nothing else. Spark's rows are cached and scaled, scikit-learn's are in a numpy array
Spark: one session per round. Each model's first fit there, on 10%, is a warm-up: it is reported but not counted.
Without Spark: a new process for each fit. A fit that takes longer than --limit minutes is stopped and reported as such.
Spark's XGBoost trains with one thread in T17's settings (one worker, one CPU per task). "xgboost" here gives that worker
all 8 threads (spark.task.cpus = 8, a session of its own); "xgboost_1_thread" is T17's setting, as an extra line.
Every model is scored on all 03-11 rows; the ones trained without Spark also on the 20,000 flows of the stream. Nothing is tuned.
"""
import argparse
import datetime
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import warnings
from importlib.metadata import version

from paper_models import FEATURES, MODELS, all_metrics, iterations, name_clusters, six_models
from prepare_comparison import SHARES

ONE_THREAD = "xgboost_1_thread"
THREADS = 8


def models_without_spark(seed):
    """The closest settings to six_models() that scikit-learn offers. Known differences are in DIFFERENCES."""
    from sklearn.cluster import KMeans
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.linear_model import LogisticRegression
    from sklearn.naive_bayes import GaussianNB
    from sklearn.svm import LinearSVC
    from xgboost import XGBClassifier
    return {"xgboost": XGBClassifier(random_state=seed, n_estimators=100, n_jobs=THREADS),
            "random_forest": RandomForestClassifier(n_estimators=50, max_depth=10, max_features="sqrt", n_jobs=THREADS,
                                                    random_state=seed),
            "svm": LinearSVC(loss="hinge", dual=True, C=1.0, max_iter=100, tol=1e-6, random_state=seed),
            "k_means": KMeans(n_clusters=2, n_init=1, max_iter=20, tol=1e-4, random_state=seed),
            "naive_bayes": GaussianNB(),
            "logistic_regression": LogisticRegression(penalty=None, max_iter=100, tol=1e-6)}


DIFFERENCES = {
    "xgboost": "Same library and settings. Spark hands the rows to a Python process first; that is part of its training time.",
    "random_forest": "scikit-learn tries every split point, Spark at most 32 per feature. Different random numbers.",
    "svm": "Another method: scikit-learn goes through the rows one by one, on one thread; Spark uses all rows per step. 100 steps "
           "at most in both, but a step is not the same work. Spark has no penalty on large weights; scikit-learn needs one "
           "(C = 1, very weak with this many rows) and applies it to the intercept too.",
    "k_means": "Other way of choosing the two starting points (k-means++ against k-means||), other meaning of the stop limit.",
    "naive_bayes": "Same method. scikit-learn uses one thread.",
    "logistic_regression": "Same method (L-BFGS), no penalty, 100 steps at most in both. The stop limit has another meaning. "
                           "scikit-learn is threaded only inside its matrix products.",
}


def note(path, **event):
    with open(path, "a") as f:
        f.write(json.dumps(event) + "\n")


def confusion(truth, predicted):
    tp, fp = int((truth & predicted).sum()), int((~truth & predicted).sum())
    return all_metrics(tp, fp, int((~truth).sum()) - fp, int(truth.sum()) - tp)


def spark_side(jobs, data, seed, events):
    """jobs: [model, share] pairs. One session for all of them."""
    from pyspark.ml.feature import VectorAssembler
    from pyspark.sql import SparkSession, functions as F
    all_threads = jobs[0][0] == "xgboost"
    builder = (SparkSession.builder.appName("training_times").master(f"local[{THREADS}]")
               .config("spark.driver.memory", "4g").config("spark.sql.shuffle.partitions", "16"))
    spark = builder.config("spark.task.cpus", THREADS if all_threads else 1).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    assemble = VectorAssembler(inputCols=FEATURES, outputCol="features")

    def read(name, *keep):
        rows = assemble.transform(spark.read.parquet(os.path.join(data, name))).select("features", "is_attack", *keep)
        if rows.rdd.getNumPartitions() != THREADS:
            rows = rows.repartition(THREADS)
        return rows.cache()

    def fit(name, rows):
        classifier = six_models(seed)["xgboost" if name == ONE_THREAD else name]
        start = time.perf_counter()
        model = classifier.fit(rows)
        return model, time.perf_counter() - start

    test = read("test")
    test.count()
    warm = read("train_10", "weight")
    warm.count()
    for name in dict.fromkeys(name for name, _ in jobs):
        note(events, event="start", model=name, share="warm-up")
        note(events, event="done", model=name, share="warm-up", training_seconds=round(fit(name, warm)[1], 3))
    warm.unpersist(blocking=True)

    for share in dict.fromkeys(share for _, share in jobs):
        start = time.perf_counter()
        rows = read(f"train_{share}", "weight")
        n = rows.count()
        reading = round(time.perf_counter() - start, 3)
        weights = {r["is_attack"]: r["weight"] for r in rows.select("is_attack", "weight").distinct().collect()}
        for name in [m for m, s in jobs if s == share]:
            note(events, event="start", model=name, share=share)
            model, seconds = fit(name, rows)
            extra, predicted = {}, model.transform(test)
            if name == "k_means":
                counts = {}
                for r in model.transform(rows).groupBy("cluster", "is_attack").count().collect():
                    counts.setdefault(r["cluster"], {})[r["is_attack"]] = r["count"]
                extra["clusters_in_training"] = named = name_clusters(counts, weights)
                attack = [c for c, info in named.items() if info["name"] == "attack"]
                predicted = predicted.withColumn("prediction", F.col("cluster").isin(attack).cast("double"))
            found = {(r["is_attack"], int(r["prediction"])): r["count"]
                     for r in predicted.groupBy("is_attack", "prediction").count().collect()}
            if (steps := iterations(name, model)) is not None:
                extra["iterations"] = steps
            note(events, event="done", model=name, share=share, rows=n, reading_seconds=reading,
                 partitions=rows.rdd.getNumPartitions(), training_seconds=round(seconds, 3),
                 unseen_day=all_metrics(*[found.get(k, 0) for k in ((1, 1), (0, 1), (0, 0), (1, 0))]), **extra)
        rows.unpersist(blocking=True)
    spark.stop()


def plain_side(jobs, data, seed, events):
    """One job per process."""
    import numpy as np
    import pandas as pd
    (name, share), = jobs

    def read(folder):
        table = pd.read_parquet(os.path.join(data, folder))
        return np.ascontiguousarray(table[FEATURES].to_numpy()), table

    models_without_spark(seed)  # loads the libraries before the clock starts
    start = time.perf_counter()
    x, table = read(f"train_{share}")
    y, weight = table["is_attack"].to_numpy(), table["weight"].to_numpy()
    reading = round(time.perf_counter() - start, 3)
    model, extra = models_without_spark(seed)[name], {}
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        note(events, event="start", model=name, share=share)
        start = time.perf_counter()
        model.fit(x) if name == "k_means" else model.fit(x, y, sample_weight=weight)
        seconds = time.perf_counter() - start
    if caught:
        extra["warnings"] = sorted({str(w.message).split("\n")[0] for w in caught})
    if name in ("svm", "k_means", "logistic_regression"):
        extra["iterations"] = int(np.max(model.n_iter_))
    attack_labels = [1]
    if name == "k_means":
        counts = {int(c): {k: int(((model.labels_ == c) & (y == k)).sum()) for k in (0, 1)} for c in np.unique(model.labels_)}
        extra["clusters_in_training"] = named = name_clusters(counts, {k: float(weight[y == k][0]) for k in (0, 1)})
        attack_labels = [c for c, info in named.items() if info["name"] == "attack"]
    for key, folder in (("unseen_day", "test"), ("stream_sample", "sample_scaled")):
        rows, table = read(folder)
        extra[key] = confusion(table["is_attack"].to_numpy() == 1, np.isin(model.predict(rows), attack_labels))
    note(events, event="done", model=name, share=share, rows=len(x), reading_seconds=reading,
         training_seconds=round(seconds, 3), **extra)


def read_events(path):
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return [json.loads(line) for line in f if line.endswith("\n")]


def watch(command, events, limit):
    """Run a child. Kill it if one fit takes longer than limit seconds. Returns its events and the fit it was killed in."""
    child = subprocess.Popen(command, start_new_session=True)
    pending = since = None
    while child.poll() is None:
        time.sleep(0.2)
        last = (read_events(events) or [{}])[-1]
        key = (last.get("model"), last.get("share")) if last.get("event") == "start" else None
        if key != pending:
            pending, since = key, time.monotonic()
        if pending and time.monotonic() - since > limit:
            os.killpg(child.pid, signal.SIGKILL)
            child.wait()
            return read_events(events), pending
    if child.returncode:
        raise SystemExit(f"FAIL {' '.join(command)} ended with code {child.returncode}")
    return read_events(events), None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/with_without")
    ap.add_argument("--report", default="docs/results/training_times.json")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--shares", type=int, nargs="+", default=SHARES)
    ap.add_argument("--models", nargs="+", default=MODELS, choices=MODELS)
    ap.add_argument("--limit", type=float, default=30, help="minutes one fit may take")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--side", choices=["spark", "plain"], help="used by the script itself: run --jobs and stop")
    ap.add_argument("--jobs", type=json.loads)
    ap.add_argument("--events")
    args = ap.parse_args()
    if args.side:
        return {"spark": spark_side, "plain": plain_side}[args.side](args.jobs, args.data, args.seed, args.events)

    # The project folder is a Windows folder seen from Linux, which is slow and uneven to read. Both sides read this copy.
    work = tempfile.mkdtemp()
    local = os.path.join(work, "data")
    shutil.copytree(args.data, local)
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "seed": args.seed,
              "threads": THREADS, "limit_minutes": args.limit, "differences": DIFFERENCES,
              "versions": {p: version(p) for p in ("pyspark", "scikit-learn", "xgboost-cpu", "numpy")},
              "settings_without_spark": {n: {k: v for k, v in m.get_params().items() if v is None or isinstance(v, (bool, int, str))
                                             or v == v} for n, m in models_without_spark(args.seed).items()},
              "runs": [], "stopped": []}

    def go(side, jobs, round_number):
        """Runs the jobs, and starts again after the one that was killed."""
        while jobs := [j for j in jobs if [side, *j] not in report["stopped"]]:
            events = os.path.join(work, f"events-{time.time_ns()}")
            done, killed = watch([sys.executable, __file__, "--side", side, "--jobs", json.dumps(jobs), "--data", local,
                                  "--seed", str(args.seed), "--events", events], events, args.limit * 60)
            finished = [e for e in done if e["event"] == "done"]
            for e in finished:
                e.pop("event")
                report["runs"].append({"side": side, "round": round_number, **e})
                print(f"round {round_number} {side:<5} {e['model']:<20} {e['share']:>7} | training {e['training_seconds']:>8.2f} s"
                      + (f" | reading {e['reading_seconds']:.2f} s | false alarms {e['unseen_day']['fp']:,}, missed "
                         f"{e['unseen_day']['fn']:,}" if "unseen_day" in e else ""), flush=True)
            if killed:
                print(f"round {round_number} {side} {killed}: stopped after {args.limit} minutes", flush=True)
                stopped = [[side, killed[0], s] for s in (args.shares if killed[1] == "warm-up" else [killed[1]])]
                report["stopped"] += stopped
            with open(args.report, "w") as f:
                json.dump(report, f, indent=1)
                f.write("\n")
            if not killed:
                return
            jobs = [j for j in jobs if j not in [[e["model"], e["share"]] for e in finished]]

    names = [ONE_THREAD if m == "xgboost" else m for m in args.models]
    for number in range(1, args.rounds + 1):
        sides = ["spark", "plain"] if number % 2 else ["plain", "spark"]
        for side in sides:
            if side == "spark":
                if "xgboost" in args.models:
                    go(side, [["xgboost", s] for s in args.shares], number)
                go(side, [[m, s] for s in args.shares for m in names], number)
            else:
                for share in args.shares:
                    for model in args.models:
                        go(side, [[model, share]], number)
    shutil.rmtree(work)
    print(f"Saved {args.report}")


if __name__ == "__main__":
    main()
