"""T25: is the scorer faster when Spark's tasks write the results themselves, instead of handing them all to one Python process?

Run on Windows, laptop plugged in, nothing else open. Standard library only:
  docker compose up -d --wait kafka
  python src/fast_test.py
  docker compose run --rm --no-deps spark python src/fast_score.py figure

The algorithm and its answers do not change; this is an improvement of the system. Same Random Forest, flows and send tool as T10.
  V0  today's way: stream_score.py, unchanged, results collected into Python, at most 20,000 flows per batch
  V1  fast_score.py: the tasks write each result to a second Kafka topic, 20,000
  V2  V0 with 50,000        V3  V1 with 50,000
Steps: `drain` (600,000 flows wait in Kafka; 1 and 4 threads with as many partitions, 3 rounds, all eight pairs in every round in shuffled order),
then `delay` (200 flows a second, 2 minutes, the first 30 s left out) and `crash` (killed once in the middle of a drain) for V0 and the best variant.
Stopped half-way, the same command goes on with the runs that are missing.

THE TWO END POINTS DIFFER. V0 and V2: a flow is scored when its result is in the Python process, as in T10. V1 and V3: when Kafka has stored the
result, by Kafka's clock. All containers share the laptop's clock. A page would need the results too, so the time when a simple reader has them is
reported as well. That reader runs during V1 and V3 and takes part of the same 4 cores, which counts against them.

What the rules written beforehand (2026-12-29, T25) leave open was decided here, before the first run on 03-11:
- "Best variant": the one of V1, V2 and V3 with the highest median at 4 threads among those that are correct in every run. Its delay and crash are
  tested even if the answer is "no clear gain".
- V1 and V3 use Spark's own Kafka writer with its default settings; no Python and no second count of a batch. The result topic has as many
  partitions as the first one. A result holds the flow ID, the prediction and the send time: less than the live page shows (no source, no truth).
- V0 and V2 do all that stream_score.py does in T10, bookkeeping included. The report also gives their speed as if the Python work after collecting
  took no time. It does not decide.
- Leaving out the first batch leaves out 20,000 flows of warm-up for V0 and V1, but 50,000 for V2 and V3, which favours V2 and V3. So the speed after the
  first 100,000 flows is reported for all. It does not decide either.
- Delay test: 1 partition and 8 threads, as in T10, batches start every second as in the demo, flows waiting are not counted.
  The delay that decides ends when Kafka has the result (V1, V3); the delay until the reader has it stands beside it.
- Crash: 4 threads, 4 partitions, one `docker kill` when a random number of results between 40% and 60% has come out (seed 42), so that the kill is not
  tied to the end of a batch. V1 and V3: lost and repeated are counted in the result topic. If V2 is the best: in the ledger of stream_score.py.
- No run is left out for being slow. A repeated run would be labelled and both reported.

`python src/fast_test.py --side-lines`, added after the run, starts nothing and changes no measurement: it only takes the medians of what the report
already holds for each run, and compares V3 with V2 and V1 with V0, which separates the new way out from the bigger batches. None of it decides.
"""
import argparse
import ctypes
import datetime
import json
import os
import random
import statistics
import sys
import uuid

from crash_test import SPARK, lines, sh, wait_for
from speed_test import Load, plan, surroundings

VARIANTS = {"V0": ("python", 20000), "V1": ("tasks", 20000), "V2": ("python", 50000), "V3": ("tasks", 50000)}
THREADS = [1, 4]
DECIDES = 4  # threads
FASTER = 1.25
SLOWER_BY = 0.2  # seconds of median delay that make a faster variant a trade
T10 = "docs/results/speed_test.json"


def judge(runs):
    """The rule for "faster". runs: the drain runs."""
    speed = {v: {t: [r["flows_per_second"] for r in runs if (r["variant"], r["threads"]) == (v, t)] for t in THREADS} for v in VARIANTS}
    out = {}
    for v in VARIANTS:
        correct = all(r["correct"] for r in runs if r["variant"] == v)
        out[v] = {"correct_in_every_run": correct}
        for t in THREADS:
            ratio = statistics.median(speed[v][t]) / statistics.median(speed["V0"][t])
            out[v][f"{t}_threads"] = {"runs": speed[v][t], "median": statistics.median(speed[v][t]), "times_V0": round(ratio, 3)}
            if t == DECIDES and v != "V0":
                apart = min(speed[v][t]) > max(speed["V0"][t])
                out[v]["slowest_run_beats_fastest_of_V0"] = apart
                out[v]["verdict"] = "out, not correct" if not correct else "faster" if ratio >= FASTER and apart else "no clear gain"
    return out


def best(verdicts):
    """None if no variant is correct."""
    able = [v for v in verdicts if v != "V0" and verdicts[v]["correct_in_every_run"]]
    return max(able, key=lambda v: verdicts[v][f"{DECIDES}_threads"]["median"], default=None)


def judge_delay(runs, variant):
    middle = {v: statistics.median(r["delay_seconds"]["median"] for r in runs if r["variant"] == v) for v in ("V0", variant)}
    longer = round(middle[variant] - middle["V0"], 3)
    out = {"median_delay": middle, "longer_by_seconds": longer, "a_trade": longer > SLOWER_BY}
    until = [r["delay_until_the_reader_has_it"]["median"] for r in runs if r["variant"] == variant and "delay_until_the_reader_has_it" in r]
    if until:
        out["median_delay_until_the_reader_has_it"] = statistics.median(until)
    return out


def checked(args):
    """T10's checks. A trial looks at correctness, not at speed, so it may run beside other containers; its report says so."""
    return {"trial": "surroundings not checked, speeds mean nothing"} if args.trial else surroundings()


def side_lines(runs):
    """Medians over the drain runs. runs: as in the report."""
    out = {}
    for t in THREADS:
        some = {v: [r for r in runs if (r["variant"], r["threads"]) == (v, t)] for v in VARIANTS}
        middle = lambda v, f: statistics.median(f(r) for r in some[v])
        per_20000 = lambda name: lambda r: r["batches"][name] / r["batches"]["flows_per_batch"] * 20000
        now, later, free = "flows_per_second", "after_the_first_100000", "flows_per_second_without_python_after_collecting"
        rows = {v: {"after_the_first_100000": middle(v, lambda r: r[later]),
                    "after_the_first_100000_times_V0": round(middle(v, lambda r: r[later]) / middle("V0", lambda r: r[later]), 3),
                    "tasks_seconds_per_20000_flows": round(middle(v, per_20000("tasks_seconds_per_batch")), 3),
                    "outside_tasks_seconds_per_20000_flows": round(middle(v, per_20000("outside_tasks_seconds_per_batch")), 3)} for v in VARIANTS}
        for v in ("V0", "V2"):  # only these do their work in Python
            speeds = [r[free] for r in some[v]]
            rows[v]["without_python_after_collecting"] = {"runs": speeds, "median": statistics.median(speeds)}
            rows[v]["python_seconds_per_20000_flows"] = round(middle(v, lambda r: 20000 / r[now] - 20000 / r[free]), 3)
        pairs = {f"{a}_against_{b}": {"ratio_of_medians": round(middle(a, lambda r: r[now]) / middle(b, lambda r: r[now]), 3),
                                      "slowest_beats_fastest": min(r[now] for r in some[a]) > max(r[now] for r in some[b])}
                 for a, b in (("V1", "V0"), ("V3", "V2"), ("V2", "V0"), ("V3", "V1"))}
        out[f"{t}_threads"] = {**rows, **pairs}
    return out


def one_run(args, kind, variant, threads, partitions):
    name = f"fast-{uuid.uuid4().hex[:8]}"
    folder, rows = f"{args.folder}/{name}", int(args.rate * args.seconds) if kind == "delay" else args.flows
    os.makedirs(folder)
    before, (way, cap) = checked(args), VARIANTS[variant]
    scorers, sender, load = [], f"{name}-sender", Load()
    book = f"{folder}/ledger.jsonl" if kind == "crash" and way == "python" else None

    def finished(container):
        return sh("docker", "inspect", "-f", "{{.State.Running}}", container).strip() == "false"

    def said(container, word):
        if word in sh("docker", "logs", container):
            return True
        if finished(container) and word not in sh("docker", "logs", container):
            raise SystemExit(f"FAIL {container} stopped by itself, see {folder}:\n{sh('docker', 'logs', container)[-3000:]}")
        return False

    def start_scorer(*extra):
        scorers.append(f"{name}-scorer-{len(scorers) + 1}")
        common = ["--topic", name, "--model", args.model, "--threads", str(threads), "--partitions", str(partitions), "--max-per-batch", str(cap)]
        if kind != "delay":
            common += ["--from-start", "--trigger", "0 seconds"]
        if kind == "crash":
            common += ["--checkpoint", f"{folder}/checkpoint"]
        if way == "tasks":
            own = ["src/fast_score.py", "score", "--folder", folder, "--stop-after", str(rows)]
        elif book:
            own = ["src/stream_score.py", "--port", "0", "--ledger", book, "--idle", "30"]
        else:
            own = ["src/stream_score.py", "--port", "0", "--times", f"{folder}/times.npz", "--stop-after", str(rows), "--idle", "600"]
        sh(*SPARK, scorers[-1], "spark", "python", *own, *common, *extra)

    def start_sender(rate):
        sh(*SPARK, sender, "spark", "python", "src/speed_tools.py", "send", "--data", args.data, "--topic", name, "--folder", folder,
           "--rate", str(rate), "--rows", str(rows), "--partitions", str(partitions), "--seed", str(args.seed))

    more = {}
    try:
        if kind == "delay":
            start_scorer()
            wait_for("the scorer", lambda: said(scorers[-1], "READY"))
            start_sender(args.rate)
            wait_for("the sender", lambda: said(sender, "START"), limit=600)
            load.start()
            wait_for("the sender to finish", lambda: said(sender, "SENT"), limit=args.seconds + 300, step=1)
        else:
            start_sender(0)
            wait_for("the sender to finish", lambda: said(sender, "SENT"), limit=600)
            load.start()
            if kind == "crash":
                goal = random.Random(args.seed).randint(int(0.4 * rows), int(0.6 * rows))
                start_scorer(*(["--say-at", str(goal)] if way == "tasks" else []))
                wait_for(f"{goal} results", lambda: len(lines(book)) >= goal if book else said(scorers[-1], "REACHED"), limit=600, step=0.05)
                sh("docker", "kill", scorers[-1])
                code = sh("docker", "inspect", "-f", "{{.State.ExitCode}}", scorers[-1]).strip()
                if code != "137" or "DONE" in sh("docker", "logs", scorers[-1]):
                    raise SystemExit(f"FAIL the kill did not hit a running scorer, exit code {code}")
                more["kill"] = {"wanted_at_results": goal, "exit_code": 137, **({"results_before_the_kill": len(lines(book))} if book else {})}
            start_scorer()
        wait_for("the scorer to finish", lambda: said(scorers[-1], "DONE"), limit=1800, step=1)
        load.over.set()
        wait_for("both to stop", lambda: finished(scorers[-1]) and finished(sender))
        sh("docker", "compose", "run", "--rm", "-T", "spark", "python", "src/fast_score.py", "analyse", "--kind", kind, "--way", way, "--data", args.data,
           "--topic", name, "--folder", folder, "--partitions", str(partitions), "--warm-up", str(args.warm_up), "--seconds", str(args.seconds),
           *(["--ledger", book] if book else []))
    finally:
        load.over.set()
        for c in (*scorers, sender):  # only the containers this run created
            with open(f"{folder}/{c}.log", "w", encoding="utf-8") as f:
                f.write(sh("docker", "logs", c, check=False))
            sh("docker", "rm", "-f", c, check=False)
    with open(f"{folder}/result.json", encoding="utf-8") as f:
        result = json.load(f)
    if kind == "crash" and more["kill"].get("results_before_the_kill", result.get("results_before_the_kill")) >= rows:
        raise SystemExit("FAIL everything was scored before the kill")
    return {**result, **more, "laptop_load_percent_every_5_s": load.percent, "folder": folder, "before": before, "after": checked(args)}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--flows", type=int, default=600000)
    ap.add_argument("--rate", type=int, default=200)
    ap.add_argument("--seconds", type=int, default=120)
    ap.add_argument("--warm-up", type=int, default=30)
    ap.add_argument("--data", default="data/speed/03-11")
    ap.add_argument("--model", default="data/models/paper/unseen_day/random_forest")
    ap.add_argument("--folder", default="data/speed/fast_runs")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--trial", choices=["V1", "V2", "V3"], help="dry run: take this variant as the best one and do not check for other containers")
    ap.add_argument("--report", default="docs/results/fast_test.json")
    ap.add_argument("--side-lines", action="store_true", help="only add the medians of the side lines to the report")
    args = ap.parse_args()
    if args.side_lines:
        with open(args.report, encoding="utf-8") as f:
            report = json.load(f)
        report["side_lines"] = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
                                "status": "calculated after the run from its report, decides nothing", **side_lines([r for r in report["runs"] if r["step"] == "drain"])}
        with open(args.report, "w", encoding="utf-8", newline="\n") as f:
            json.dump(report, f, indent=1)
            f.write("\n")
        print(json.dumps(report["side_lines"], indent=1))
        return
    # Windows must not go to sleep during the test. Ends with this process.
    ctypes.windll.kernel32.SetThreadExecutionState(0x80000001)
    with open(f"{args.data}/about.json", encoding="utf-8") as f:
        about = json.load(f)
    settings = {k: getattr(args, k) for k in ("rounds", "flows", "rate", "seconds", "warm_up", "model", "seed", "trial")}
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "settings": settings, "messages": about,
              "variants": {v: {"results_leave_through": w, "flows_per_batch": n} for v, (w, n) in VARIANTS.items()}, "runs": []}
    if os.path.exists(args.report):
        with open(args.report, encoding="utf-8") as f:
            report = json.load(f)
        if report["settings"] != settings:
            raise SystemExit(f"FAIL {args.report} was made with other settings")

    def save():
        with open(args.report, "w", encoding="utf-8", newline="\n") as f:
            json.dump(report, f, indent=1)
            f.write("\n")

    def do(step, round_, variant, threads, partitions):
        key = {"step": step, "round": round_, "variant": variant, "threads": threads, "partitions": partitions}
        if not any(all(r[k] == v for k, v in key.items()) for r in report["runs"]):
            print(f"{datetime.datetime.now():%H:%M:%S} {key}", flush=True)
            report["runs"].append({**key, **one_run(args, step, variant, threads, partitions)})
            save()
            r = report["runs"][-1]
            print("   ", {k: r[k] for k in ("correct", "repeats", "flows_per_second", "delay_seconds", "lost") if k in r}, flush=True)

    def of(step):
        return [r for r in report["runs"] if r["step"] == step]

    print(sh("docker", "compose", "run", "--rm", "-T", "spark", "python", "src/fast_score.py", "clean").strip().splitlines()[-1], flush=True)
    for round_, (variant, threads) in plan([(v, t) for v in VARIANTS for t in THREADS], args.rounds, args.seed):
        do("drain", round_, variant, threads, threads)
    report["verdicts"] = judge(of("drain"))
    with open(T10, encoding="utf-8") as f:
        old = json.load(f)["scaling"]
    report["V0_against_T10"] = {t: {"now": report["verdicts"]["V0"][f"{t}_threads"]["median"], "T10": old[str(t)]["median"]} for t in THREADS}
    report["best_variant"] = chosen = args.trial or best(report["verdicts"])
    save()
    if not chosen:
        raise SystemExit("No variant is correct, so there is nothing more to test")
    for round_, variant in plan(["V0", chosen], args.rounds, args.seed):
        do("delay", round_, variant, 8, 1)
    report["delay_verdict"] = judge_delay(of("delay"), chosen)
    save()
    do("crash", 1, chosen, 4, 4)
    save()
    print(json.dumps({k: report[k] for k in ("verdicts", "V0_against_T10", "best_variant", "delay_verdict")}, indent=1))
    print(f"Saved {args.report}")


if __name__ == "__main__":
    main()
