"""T20, step 3: the same 20,000 flows through Kafka and Spark, compared flow by flow with the batch predictions.

Run on Windows, after src/prepare_comparison.py. Standard library only:
  docker compose up -d --wait kafka
  python src/stream_vs_batch.py

For each of the six saved T17 models, one after another: a new Kafka topic, src/stream_score.py with that model and without the
live page, and src/replay.py at 200 flows a second. Each flow carries the ID it has in the batch, so predictions are compared by ID.
Delay runs from sending a flow to having its prediction. Spark collects flows for up to a second before it scores them.
"""
import argparse
import datetime
import json
import os
import statistics
import sys
import uuid

import ledger
from crash_test import SPARK, account, lines, sh, wait_for

MODELS = ["xgboost", "random_forest", "svm", "k_means", "naive_bayes", "logistic_regression"]


def accuracy(rows):
    """rows: (truth, prediction) pairs."""
    n = {(t, p): 0 for t in (0, 1) for p in (0, 1)}
    for truth, prediction in rows:
        n[truth, int(prediction)] += 1
    attacks, benign = n[1, 1] + n[1, 0], n[0, 0] + n[0, 1]
    return {"accuracy": round((n[1, 1] + n[0, 0]) / (attacks + benign), 6),
            "balanced_accuracy": round((n[1, 1] / attacks + n[0, 0] / benign) / 2, 6),
            "false_alarms": n[0, 1], "missed_attacks": n[1, 0]}


def compare(batch, rows):
    """batch: {flow ID: (truth, prediction)}. rows: ledger lines. The first score of a flow counts."""
    stream = {}
    for flow, _, truth, prediction, wait in rows:
        stream.setdefault(flow, (truth, prediction, wait))
    if set(stream) != set(batch):
        raise SystemExit(f"FAIL {len(set(batch) - set(stream))} flows missing, {len(set(stream) - set(batch))} unknown")
    waits = sorted(w for _, _, w in stream.values())
    return {"flows": len(stream), "batch": accuracy(batch.values()), "stream": accuracy(v[:2] for v in stream.values()),
            "different_truth": sum(stream[i][0] != batch[i][0] for i in batch),
            "different_predictions": sum(stream[i][1] != batch[i][1] for i in batch),
            "flows_with_another_prediction": sorted(i for i in batch if stream[i][1] != batch[i][1])[:20],
            "delay_seconds": {"median": round(statistics.median(waits), 3),
                              "95th_percentile": waits[int(0.95 * len(waits))], "largest": waits[-1]}}


def stream(model, args, folder, extra=()):
    topic = f"{os.path.basename(folder)}-{model.replace('_', '-')}"
    book, sent, scorer = f"{folder}/{model}.jsonl", f"{folder}/{model}_sent.txt", f"{topic}-scorer"

    def finished():
        return sh("docker", "inspect", "-f", "{{.State.Running}}", scorer).strip() == "false"

    def ready():
        if finished():
            raise SystemExit(f"FAIL the scorer stopped by itself:\n{sh('docker', 'logs', scorer)[-3000:]}")
        return "READY" in sh("docker", "logs", scorer)

    try:
        sh(*SPARK, scorer, "spark", "python", "src/stream_score.py", "--topic", topic, "--model", f"{args.models}/{model}",
           "--ledger", book, "--port", "0", "--idle", "20", *extra)
        wait_for("the scorer", ready)
        out = sh("docker", "compose", "run", "--rm", "-T", "spark", "python", "-W", "ignore", "src/replay.py", "--topic", topic,
                 "--data", f"{args.data}/sample", "--rows", str(args.rows), "--rate", str(args.rate), "--sent-log", sent)
        print(out[out.rindex("Sent "):].strip(), flush=True)
        wait_for("the scorer to finish", finished)
        log = sh("docker", "logs", scorer)
        with open(f"{folder}/{model}.log", "w", encoding="utf-8") as f:
            f.write(log)
        if "DONE" not in log:
            raise SystemExit(f"FAIL the scorer did not finish:\n{log[-3000:]}")
    finally:
        sh("docker", "rm", "-f", scorer, check=False)  # only the container this run created
    rows, broken = ledger.read(book)
    found = account(lines(sent), rows)
    counts = {k: found[k] for k in ("sent", "lost", "extra_scores", "scored_but_never_sent")}
    if broken or counts != {"sent": args.rows, "lost": 0, "extra_scores": 0, "scored_but_never_sent": 0}:
        raise SystemExit(f"FAIL {model}: {counts}, broken lines {broken}")
    return counts, rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/with_without")
    ap.add_argument("--models", default="data/models/paper/unseen_day")
    ap.add_argument("--only", nargs="+", choices=MODELS, default=MODELS)
    ap.add_argument("--rows", type=int, default=20000)
    ap.add_argument("--rate", type=float, default=200, help="flows per second, as in the demo")
    ap.add_argument("--report", default="docs/results/stream_vs_batch.json")
    args = ap.parse_args()
    folder = f"{args.data}/stream/t20-{uuid.uuid4().hex[:6]}"
    os.makedirs(folder)
    with open(f"{args.data}/batch.jsonl", encoding="utf-8") as f:
        batch = [json.loads(line) for line in f]
    truths = [truth for _, truth, _ in batch]
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "sample_seed": 42, "flows": len(batch), "attacks": sum(truths), "benign": len(truths) - sum(truths),
              "flows_per_second": args.rate, "ledgers": folder,
              "always_attack": accuracy((t, 1) for t in truths), "models": {}}
    for model in args.only:
        counts, rows = stream(model, args, folder)
        report["models"][model] = {**counts, **compare({i: (t, p[model]) for i, t, p in batch}, rows)}
        print(model, json.dumps(report["models"][model]), flush=True)
        with open(args.report, "w", encoding="utf-8", newline="\n") as f:
            json.dump(report, f, indent=2)
            f.write("\n")
    print(f"Saved {args.report}")


if __name__ == "__main__":
    main()
