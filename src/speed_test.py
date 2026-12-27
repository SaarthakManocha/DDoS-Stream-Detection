"""T10: how many flows a second can the demo's pipeline score, how long do flows wait, and do more threads help?

Run on Windows, laptop plugged in, nothing else open. Standard library only:
  docker compose up -d --wait kafka
  docker compose run --rm spark python src/speed_tools.py prepare
  python src/speed_test.py

Model: the Random Forest of T17, live page off. Every run gets a new Kafka topic, a new scorer and a new sender, in containers of their own.
  sweep     100 to 4,000 flows a second, 2 minutes each, the first 30 seconds left out, 3 rounds in shuffled order; then the rate is
            doubled until one fails. One topic partition, as in the demo, so Spark scores in one task whatever the number of threads
  drain     200,000 flows are already in Kafka; how many a second are scored with 1, 4 and 8 threads and as many partitions
  threads   the lowest rate that failed, again with 1, 4 and 8 threads and as many partitions
  extra     only with --steps extra, added after seeing the results of the other three and changing none of them: 8,000 once more, because
            one of its runs was probably disturbed, and 16,000, because 8,000 did not overload any number of threads
A rate passes when in all 3 runs the sender reached 95% of it, the waiting flows did not grow by a second of traffic or more in the
counted 90 seconds, and the 95th percentile of the delay is under 5 s. All times are taken inside the containers.
Stopped half-way, the same command goes on with the runs that are missing. No attack traffic is made: the flows are recorded rows.
"""
import argparse
import ctypes
import datetime
import json
import os
import random
import statistics
import sys
import threading
import time
import uuid

from crash_test import SPARK, sh, wait_for

RATES = [100, 250, 500, 1000, 2000, 4000]
THREADS = [1, 4, 8]
ROUNDS = 3
# Added after the first results, see step "extra": (rate, threads, partitions).
EXTRA = [(8000, 8, 1), (16000, 8, 1), (16000, 4, 4), (16000, 8, 8)]
PROJECT = "ddos-stream-detection-"
OURS = "speed-"


def plan(values, rounds, seed):
    """Every value once a round, each round in its own order."""
    order = random.Random(seed)
    return [(r, v) for r in range(1, rounds + 1) for v in order.sample(values, len(values))]


def lowest_failing(runs):
    """runs: [(rate, passed)]. A rate fails when any of its runs does."""
    failed = [rate for rate, passed in runs if not passed]
    return min(failed) if failed else None


def cores(before, after):
    """Processor time used per second of real time between two readings of one container."""
    return round((after["used"] - before["used"]) / (after["time"] - before["time"]), 2)


def reading(container):
    out = sh("docker", "exec", container, "sh", "-c", "date +%s.%N; cat /sys/fs/cgroup/cpu.stat; head -1 /proc/stat").split("\n")
    ticks = [int(x) for x in next(line for line in out if line.startswith("cpu ")).split()[1:9]]
    return {"time": float(out[0]), "used": int(next(line for line in out if line.startswith("usage_usec")).split()[1]) / 1e6,
            "whole": (sum(ticks) - ticks[3] - ticks[4]) / 100}  # all but idle and waiting for the disk


def windows_times():
    """Idle and total processor time of all threads of the laptop since it started, as Windows counts them."""
    idle, kernel, user = (ctypes.c_ulonglong() for _ in range(3))
    ctypes.windll.kernel32.GetSystemTimes(ctypes.byref(idle), ctypes.byref(kernel), ctypes.byref(user))
    return idle.value, kernel.value + user.value  # kernel time includes the idle time


class Load(threading.Thread):
    """Load of the laptop as Windows reports it, every 5 seconds, to see whether something else was busy."""

    def __init__(self):
        super().__init__(daemon=True)
        self.over, self.percent, self.start_time = threading.Event(), [], time.time()

    def run(self):
        before = windows_times()
        while not self.over.wait(5):
            now = windows_times()
            self.percent.append(round(100 * (1 - (now[0] - before[0]) / (now[1] - before[1]))))
            before = now


def surroundings():
    """Who else could disturb the run. Another project's container stops the test: the owner decides about it."""
    names = sh("docker", "ps", "--format", "{{.Names}}").split()
    strangers = [n for n in names if n != f"{PROJECT}kafka-1"]
    if strangers:
        raise SystemExit(f"FAIL other containers are running: {strangers}")
    battery, load = sh("powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Battery).BatteryStatus; "
                       "(Get-CimInstance Win32_Processor).LoadPercentage").split()
    if battery == "1":
        raise SystemExit("FAIL the laptop runs on its battery")
    return {"at": f"{datetime.datetime.now():%Y-%m-%d %H:%M:%S}", "containers": names, "plugged_in": True, "laptop_load_percent": int(load)}


def one_run(args, partitions, threads, rate):
    name = f"{OURS}{uuid.uuid4().hex[:8]}"
    folder = f"{args.folder}/{name}"
    os.makedirs(folder)
    before = surroundings()
    rows = int(rate * args.seconds) if rate else args.drain_flows
    scorer, sender = f"{name}-scorer", f"{name}-sender"

    def finished(container):
        return sh("docker", "inspect", "-f", "{{.State.Running}}", container).strip() == "false"

    def said(container, word):
        if word in sh("docker", "logs", container):
            return True
        if finished(container) and word not in sh("docker", "logs", container):
            raise SystemExit(f"FAIL {container} stopped by itself, see {folder}:\n{sh('docker', 'logs', container)[-3000:]}")
        return False

    def start_scorer(*extra):
        sh(*SPARK, scorer, "spark", "python", "src/stream_score.py", "--topic", name, "--model", args.model, "--port", "0",
           "--times", f"{folder}/times.npz", "--threads", str(threads), "--partitions", str(partitions), "--stop-after", str(rows),
           "--idle", "600", *extra)

    def start_sender(*extra):
        sh(*SPARK, sender, "spark", "python", "src/speed_tools.py", "send", "--data", args.data, "--topic", name, "--folder", folder,
           "--rate", str(rate), "--rows", str(rows), "--partitions", str(partitions), "--seed", str(args.seed), *extra)

    processor, load = None, Load()
    try:
        if rate:
            start_scorer()
            wait_for("the scorer", lambda: said(scorer, "READY"))
            start_sender("--count")
            wait_for("the sender", lambda: said(sender, "START"), limit=600, step=0.1)
            load.start()
            started, watched = time.time(), {"scorer": scorer, "sender": sender, "kafka": f"{PROJECT}kafka-1"}
            time.sleep(args.warm_up)
            first = {k: reading(c) for k, c in watched.items()}
            time.sleep(max(0.0, started + args.seconds - 4 - time.time()))
            last = {k: reading(c) for k, c in watched.items()}
            processor = {k: cores(first[k], last[k]) for k in watched}
            processor["all_of_docker"] = round((last["kafka"]["whole"] - first["kafka"]["whole"]) / (last["kafka"]["time"] - first["kafka"]["time"]), 2)
            load.over.set()
            wait_for("the sender to finish", lambda: said(sender, "SENT"), limit=args.seconds + 300)
        else:
            start_sender()
            wait_for("the sender to finish", lambda: said(sender, "SENT"), limit=300)
            start_scorer("--from-start", "--max-per-batch", str(args.max_per_batch), "--trigger", "0 seconds")
        wait_for("the scorer to finish", lambda: said(scorer, "DONE"), limit=1800, step=1)
        wait_for("both to stop", lambda: finished(scorer) and finished(sender))
        print(sh("docker", "compose", "run", "--rm", "-T", "spark", "python", "src/speed_tools.py", "analyse", "--data", args.data,
                 "--topic", name, "--folder", folder, "--rate", str(rate), "--warm-up", str(args.warm_up),
                 "--seconds", str(args.seconds)).strip().splitlines()[-1], flush=True)
    finally:
        for c in (scorer, sender):  # only the containers this run created
            log = sh("docker", "logs", c, check=False)
            with open(f"{folder}/{c}.log", "w", encoding="utf-8") as f:
                f.write(log)
            sh("docker", "rm", "-f", c, check=False)
    with open(f"{folder}/result.json", encoding="utf-8") as f:
        result = json.load(f)
    if processor:
        result["processor_cores_used"] = processor
        result["laptop_load_percent_every_5_s"] = load.percent
    return {**result, "folder": folder, "before": before, "after": surroundings()}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--steps", nargs="+", choices=["sweep", "drain", "threads", "extra"], default=["sweep", "drain", "threads"])
    ap.add_argument("--rates", type=int, nargs="+", default=RATES)
    ap.add_argument("--threads", type=int, nargs="+", default=THREADS)
    ap.add_argument("--rounds", type=int, default=ROUNDS)
    ap.add_argument("--seconds", type=int, default=120)
    ap.add_argument("--warm-up", type=int, default=30)
    ap.add_argument("--drain-flows", type=int, default=200000)
    ap.add_argument("--max-per-batch", type=int, default=20000)
    ap.add_argument("--data", default="data/speed/03-11")
    ap.add_argument("--model", default="data/models/paper/unseen_day/random_forest")
    ap.add_argument("--folder", default="data/speed/runs")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--report", default="docs/results/speed_test.json")
    args = ap.parse_args()
    # Windows must not go to sleep during the test. Ends with this process.
    ctypes.windll.kernel32.SetThreadExecutionState(0x80000001)
    with open(f"{args.data}/about.json", encoding="utf-8") as f:
        about = json.load(f)
    settings = {k: getattr(args, k) for k in ("seconds", "warm_up", "drain_flows", "max_per_batch", "model", "seed")}
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "settings": settings,
              "messages": about, "runs": []}
    if os.path.exists(args.report):
        with open(args.report, encoding="utf-8") as f:
            report = json.load(f)
        if report["settings"] != settings:
            raise SystemExit(f"FAIL {args.report} was made with other settings")

    def save():
        with open(args.report, "w", encoding="utf-8", newline="\n") as f:
            json.dump(report, f, indent=1)
            f.write("\n")

    def do(step, round_, rate, threads, partitions):
        key = {"step": step, "round": round_, "rate": rate, "threads": threads, "partitions": partitions}
        if not any(all(r[k] == v for k, v in key.items()) for r in report["runs"]):
            print(f"{datetime.datetime.now():%H:%M:%S} {key}", flush=True)
            report["runs"].append({**key, **one_run(args, partitions, threads, rate)})
            save()
            short = {k: v for k, v in report["runs"][-1].items() if k not in ("before", "after", "folder")}
            print(json.dumps(short), flush=True)

    def failing():
        return lowest_failing([(r["rate"], r["passed"]) for r in report["runs"] if r["step"] == "sweep"])

    if "sweep" in args.steps:
        for round_, rate in plan(args.rates, args.rounds, args.seed):
            do("sweep", round_, rate, 8, 1)
        rate = max(args.rates)
        while failing() is None:
            rate *= 2
            for round_ in range(1, args.rounds + 1):
                do("sweep", round_, rate, 8, 1)
        report["lowest_failing_rate"] = failing()
        report["highest_passing_rate"] = max((r["rate"] for r in report["runs"] if r["step"] == "sweep" and r["rate"] < failing()), default=None)
        save()
    if "drain" in args.steps:
        for round_, threads in plan(args.threads, args.rounds, args.seed):
            do("drain", round_, 0, threads, threads)
        speed = {t: [r["flows_per_second"] for r in report["runs"] if r["step"] == "drain" and r["threads"] == t] for t in args.threads}
        one = statistics.median(speed[args.threads[0]])
        report["scaling"] = {t: {"runs": v, "median": statistics.median(v), "times_one_thread": round(statistics.median(v) / one, 2)}
                             for t, v in speed.items()}
        save()
    if "threads" in args.steps:
        for round_, threads in plan(args.threads, args.rounds, args.seed + 1):
            do("threads", round_, report["lowest_failing_rate"], threads, threads)
    if "extra" in args.steps:
        for round_, (rate, threads, partitions) in plan(EXTRA, args.rounds, args.seed + 2):
            do("extra", round_, rate, threads, partitions)
    print(f"Saved {args.report}")


if __name__ == "__main__":
    main()
