"""T14: kill the scorer in the middle of a replay, start it again, and account for every flow.

Run on Windows, not in a container, because it has to kill one. Standard library only:
  docker compose up -d --wait kafka
  python src/crash_test.py

Three runs of the same 5,000 recorded flows (seed 42), each with its own Kafka topic and three `docker kill`:
  checkpoint     fixed checkpoint folder; killed when 1,000, 2,500 and 4,000 flows have been sent,
                 whatever the scorer is doing at that moment
  no_checkpoint  the scorer as it is started for the demo, killed at the same points
  worst_moment   fixed checkpoint, and each kill falls between saving a batch and Spark marking it done.
                 The scorer is made to wait there (--hold), because a kill cannot be timed to hit that gap
The runs go one after another: side by side they slow each other down and stretch every restart.
A kill waits until the restarted scorer is ready again. Lost: sent but in no ledger line. Scored twice: in more than one.
"""
import argparse
import datetime
import json
import os
import statistics
import subprocess
import sys
import time
import uuid

import ledger

RUNS = {"checkpoint": (True, 0), "no_checkpoint": (False, 0), "worst_moment": (True, 2)}
SPARK = ["docker", "compose", "run", "-d", "--name"]
LIMIT = 180  # seconds to wait for any one step


def sh(*command, check=True):
    r = subprocess.run(command, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if check and r.returncode:
        raise SystemExit(f"FAIL {' '.join(command)}\n{r.stderr[-2000:]}")
    return r.stdout + r.stderr


def wait_for(what, condition, limit=LIMIT, step=0.2):
    end = time.time() + limit
    while not (value := condition()):
        if time.time() > end:
            raise SystemExit(f"FAIL waited {limit}s for {what}")
        time.sleep(step)
    return value


def lines(path):
    """Whole lines only: the last one may still be being written."""
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return f.read().split("\n")[:-1]


def spans(places):
    """[3, 4, 5, 9] -> [[3, 5], [9, 9]]"""
    out = []
    for p in sorted(places):
        if out and out[-1][1] == p - 1:
            out[-1][1] = p
        else:
            out.append([p, p])
    return out


def account(sent, rows):
    """sent: IDs Kafka confirmed. rows: ledger lines. Everything the test reports about single flows."""
    if len(set(sent)) != len(sent):
        raise SystemExit("FAIL an ID was sent twice")
    first, extra, changed = {}, 0, 0
    twice = set()
    for row in rows:
        if row[0] in first:
            extra += 1
            twice.add(row[0])
            changed += row[3] != first[row[0]][3]
        else:
            first[row[0]] = row
    lost = [i for i in sent if i not in first]
    kept = [first[i] for i in sent if i in first]
    waits = [r[4] for r in kept]
    return {"sent": len(sent), "lines_in_ledger": len(rows), "lost": len(lost),
            "lost_places_in_replay": spans(int(i.split("-")[1]) for i in lost),
            "flows_scored_twice_or_more": len(twice), "extra_scores": extra,
            "repeats_with_another_prediction": changed,
            "after_removing_repeats": {"scored": len(first), "lost": len(lost), "scored_twice": 0},
            "scored_but_never_sent": len(first) - len(kept),
            "missed_attacks": sum(r[2] == 1 and r[3] == 0 for r in kept),
            "false_alarms": sum(r[2] == 0 and r[3] == 1 for r in kept),
            "seconds_from_sending_to_score": {"median": round(statistics.median(waits), 3), "maximum": max(waits)}
            if waits else None}


def run(name, args, base):
    fixed, hold = RUNS[name]
    tag = f"{name.replace('_', '-')}-{uuid.uuid4().hex[:6]}"
    folder, topic = f"{base}/{tag}", f"crash-{tag}"
    os.makedirs(folder)
    book, sent_log = f"{folder}/ledger.jsonl", f"{folder}/sent.txt"
    options = ["--checkpoint", f"{folder}/checkpoint"] if fixed else []
    names = []

    def start_scorer():
        names.append(f"{topic}-scorer-{len(names) + 1}")
        sh(*SPARK, names[-1], "spark", "python", "src/stream_score.py", "--topic", topic, "--ledger", book,
           "--port", "0", "--wait", "60", "--idle", str(args.idle), "--hold", str(hold), *options)
        return time.time()

    def running(container):
        return sh("docker", "inspect", "-f", "{{.State.Running}}", container).strip() == "true"

    def ready():
        if "READY" in sh("docker", "logs", names[-1]):
            return True
        if not running(names[-1]):
            raise SystemExit(f"FAIL the scorer stopped by itself:\n{sh('docker', 'logs', names[-1])[-3000:]}")

    kills, replay = [], f"{topic}-replay"
    try:
        start_scorer()
        wait_for("the first scorer", ready)
        sh(*SPARK, replay, "spark", "python", "src/replay.py", "--topic", topic, "--rate", str(args.rate),
           "--rows", str(args.rows), "--seed", str(args.seed), "--sent-log", sent_log)
        for share in args.kill_at:
            goal = int(share * args.rows)
            wait_for(f"{goal} sent flows", lambda: len(lines(sent_log)) >= goal, step=0.05)
            if hold:
                before = len(lines(book))
                wait_for("a saved batch", lambda: len(lines(book)) > before, step=0.02)
            sh("docker", "kill", names[-1])
            killed, sent = time.time(), len(lines(sent_log))
            code = sh("docker", "inspect", "-f", "{{.State.ExitCode}}", names[-1]).strip()
            if code != "137":
                raise SystemExit(f"FAIL expected exit code 137 after the kill, got {code}")
            if sent >= args.rows:
                raise SystemExit("FAIL the replay was over before the kill; use a lower --rate")
            kills.append({"flows_sent": sent, "flows_in_ledger": len(ledger.read(book)[0]), "exit_code": 137})
            print(f"{name}: killed at {kills[-1]}", flush=True)
            start_scorer()
            wait_for("the restarted scorer", ready)
            kills[-1].update(seconds_until_ready_again=round(time.time() - killed, 1),
                             flows_sent_until_then=len(lines(sent_log)) - sent)
        wait_for("the end of the replay", lambda: not running(replay))
        if "Sent" not in sh("docker", "logs", replay):
            raise SystemExit(f"FAIL replay: {sh('docker', 'logs', replay)[-2000:]}")
        wait_for("the scorer to finish", lambda: not running(names[-1]))
        last = sh("docker", "logs", names[-1])
        # Without a checkpoint the last scorer may find nothing left to score. That is a result, not an error.
        if "DONE" not in last and "no flows arrived" not in last:
            raise SystemExit(f"FAIL the last scorer did not finish:\n{last[-3000:]}")
        for n in names:
            with open(f"{folder}/{n}.log", "w", encoding="utf-8") as f:
                f.write(sh("docker", "logs", n))
        end = sh("docker", "compose", "exec", "-T", "kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                 "--bootstrap-server", "kafka:9092", "--topic", topic).strip().splitlines()[-1]
    finally:
        # Only the containers this run created.
        sh("docker", "rm", "-f", *names, replay, check=False)
    rows, broken = ledger.read(book)
    out = {"fixed_checkpoint": fixed, "hold_seconds": hold, "kills": kills,
           "messages_in_kafka_topic": int(end.rsplit(":", 1)[1]), "broken_ledger_lines": broken,
           **account(lines(sent_log), rows)}
    if not out["sent"] == out["messages_in_kafka_topic"] == args.rows:
        raise SystemExit(f"FAIL sent {out['sent']}, in Kafka {out['messages_in_kafka_topic']}, wanted {args.rows}")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", nargs="+", choices=list(RUNS), default=list(RUNS))
    ap.add_argument("--rows", type=int, default=5000)
    ap.add_argument("--rate", type=float, default=30, help="flows per second; low, so that each restart fits in")
    ap.add_argument("--kill-at", type=float, nargs="+", default=[0.2, 0.5, 0.8], help="shares of --rows")
    ap.add_argument("--idle", type=int, default=15)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--folder", default="data/crash_test")
    ap.add_argument("--report", default="docs/results/crash_test.json")
    args = ap.parse_args()
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "seed": args.seed, "flows": args.rows, "flows_per_second": args.rate, "runs": {}}
    for name in args.runs:
        report["runs"][name] = run(name, args, args.folder)
        print(json.dumps({name: report["runs"][name]}, indent=1), flush=True)
    with open(args.report, "w", encoding="utf-8", newline="\n") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(f"Saved {args.report}")


if __name__ == "__main__":
    main()
