"""T19, T31: start the demo the way a presenter does and report whether it works without help.

Run on Windows, nothing else open. It closes Docker Desktop once, and refuses to if a container of another project is running:
  python src/demo_test.py                      all steps, about an hour
  python src/demo_test.py --steps after_kill   only some

  docker_closed   Docker Desktop is closed before; both parts to the normal end
  killed          the script is killed 40 s into the first replay, as in a crash; its containers must be left behind
  after_kill      started again without cleaning up by hand; both parts to the normal end
  ctrl_c_start    Ctrl+C while the scorer starts
  ctrl_c_replay   Ctrl+C in the first replay, with a Kafka that ran before; that Kafka must survive
  ctrl_c_part_2   --part 2, and Ctrl+C right after the alert
  part_3, old     --part 3 and --part old, each to the normal end
The first three are the three starts in a row. Time is taken from the command to the line that says the page is ready.
Part 1 is compared with T21: the same rules on the batch scores, with the sending times of this run. Part 2 is compared with T30, by src/two_stage_live.py, which
also compares every part with its offline run. --part old is compared with T16, by src/live_alert.py.
"""
import argparse
import ctypes
import datetime
import json
import os
import subprocess
import sys
import threading
import time
from collections import Counter

from crash_test import sh, wait_for
from response_test import SAME, offline, read
from respond import summary

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import demo  # noqa: E402

STEPS = ["docker_closed", "killed", "after_kill", "ctrl_c_start", "ctrl_c_replay", "ctrl_c_part_2", "part_3", "old"]
CTRL_C = "import ctypes, sys; k = ctypes.windll.kernel32; k.FreeConsole(); k.AttachConsole(int(sys.argv[1])); k.SetConsoleCtrlHandler(None, True); k.GenerateConsoleCtrlEvent(0, 0)"


class Presenter:
    """Starts demo.py, reads what it says and presses Enter."""

    def __init__(self, *options):
        ctypes.windll.kernel32.SetConsoleCtrlHandler(None, False)  # else the demo could inherit "ignore Ctrl+C"
        self.start, self.lines = time.time(), []
        self.process = subprocess.Popen([sys.executable, "demo.py", "--no-browser", *options], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                        text=True, encoding="utf-8", creationflags=subprocess.CREATE_NO_WINDOW)  # its own, invisible console
        threading.Thread(target=self.listen, daemon=True).start()

    def listen(self):
        for line in self.process.stdout:
            self.lines.append((round(time.time() - self.start, 1), line.rstrip()))
            print(f"  {self.lines[-1][0]:>6} | {line.rstrip()}", flush=True)

    def said(self, text):
        return next((at for at, line in self.lines if text in line), None)

    def until(self, text, limit=420):
        def heard():
            if self.said(text) is None and self.process.poll() is not None:
                time.sleep(1)
                if self.said(text) is None:
                    raise SystemExit(f"FAIL the demo ended before it said: {text}")
            return self.said(text)
        return wait_for(text, lambda: heard() is not None, limit) and self.said(text)

    def enter(self, after=3):
        time.sleep(after)
        self.process.stdin.write("\n")
        self.process.stdin.flush()

    def ctrl_c(self):
        subprocess.run([sys.executable, "-c", CTRL_C, str(self.process.pid)], creationflags=subprocess.CREATE_NO_WINDOW, check=True)


class Memory(threading.Thread):
    """Most memory each container used, asked every few seconds, and the most all of them used together."""

    def __init__(self):
        super().__init__(daemon=True)
        self.over, self.peak = threading.Event(), {}
        self.start()

    def run(self):
        while not self.over.wait(2):
            now = {}
            for line in sh("docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}}", check=False).splitlines():
                name, used = line.split()[:2]
                if used[0].isdigit():
                    now[name.replace("ddos-stream-detection-", "")] = demo.gib(used)
            now["together"] = sum(now.values())
            for name, used in now.items():
                self.peak[name] = max(self.peak.get(name, 0), round(used, 2))

    def stop(self):
        self.over.set()
        self.join()
        return self.peak


def left():
    """Containers of the demo that still exist, and whether Kafka runs."""
    return {"demo_containers": sorted(sh("docker", "ps", "-a", "--filter", "label=ddos-demo", "--format", "{{.Names}} {{.State}}").splitlines()),
            "kafka_runs": bool(sh("docker", "compose", "ps", "-q", "--status", "running", "kafka").strip())}


def newest():
    return "data/demo/" + max(n for n in os.listdir("data/demo") if n[:2] == "20")


def part_1(folder):
    """The live log against the same rules on the batch scores, and against T21's report."""
    live = sorted(read(f"{folder}/responses.jsonl"), key=lambda r: r["offset"])
    scores = {s["replay_id"]: s for s in read("data/response/sample_scores.jsonl")}
    with open("data/models/response/types.json", encoding="utf-8") as f:
        again = offline(live, scores, json.load(f)["cutoff"])
    with open("docs/results/response_live.json", encoding="utf-8") as f:
        old = json.load(f)
    with open(f"{folder}/run.json", encoding="utf-8") as f:
        page = json.load(f)["part_1"]
    with open(f"{folder}/sent.txt", encoding="utf-8") as f:
        sent = f.read().split()
    flagged = [r["attack_probability"] >= 0.5 for r in live]
    counts = {"flagged": sum(flagged), "missed": sum(r["is_attack"] and not f for r, f in zip(live, flagged)),
              "false_alarms": sum(f and not r["is_attack"] for r, f in zip(live, flagged))}
    before = Counter()
    for kind in old["by_type"].values():
        before.update(kind["classes"])
    classes = Counter(r["class"] for r in live)
    return {"sent": len(sent), "scored": len(live), "every_sent_flow_once": sorted(sent) == sorted(r["flow"] for r in live), **counts,
            "page_shows_the_same": all(page[k] == v for k, v in counts.items()) and page["scored"] == len(live) and page["response"]["classes"] == dict(classes)
            and page["response"]["risks"] == dict(Counter(r["risk"] for r in live)),
            "live_and_offline_differ": {k: sum(a[k] != b[k] for a, b in zip(live, again)) for k in SAME},
            "classes": dict(classes), "classes_as_in_t21": classes == +before, "flagged_in_t21": old["ledger_flagged"],
            "risks": dict(Counter(r["risk"] for r in live)), "stopped": summary(live)["stopped"],
            "stopped_in_t21": old["decision_immediate"]["stopped"],
            "delay_seconds": {"median": round(page["latency_median"], 3), "largest": round(page["latency_max"], 3)}, "warm_up_flows": page["warm_up"]}


def flood(folder, earlier):
    with open(f"{folder}/alert.json") as f:
        new = json.load(f)
    with open(f"docs/results/{earlier}.json") as f:
        old = json.load(f)
    same = {k: new["compared_with_offline"][k] == old["compared_with_offline"][k] for k in old["compared_with_offline"]}
    return {"flows_counted": new["flows_counted"], "flows_earlier": old["flows_counted"], "compared_with_offline": new["compared_with_offline"],
            "compared_with": earlier, "all_of_this_as_earlier": all(same.values()), "first_alert": new["first_alert"],
            "first_alert_earlier": old["first_alert"]}


def finish(p):
    """From the last Enter but one to the end of the program. The longest replay takes 10 minutes."""
    p.until(">>> Press Enter to end", 900)
    p.enter()
    p.process.wait(180)


def single(p, part, earlier):
    """One part with a flood alert, started alone."""
    found = {"seconds_to_page": p.until(f"READY {part}", 600)}
    memory = Memory()
    p.until(">>> Press Enter for part")
    p.enter()
    finish(p)
    found.update(peak_memory_gib=memory.stop(), exit_code=p.process.returncode)
    folder = newest()
    with open(f"{folder}/run.json", encoding="utf-8") as f:
        record = json.load(f)
    return {**found, "folder": folder, "seconds": record["seconds"], "ended": record["ended"], "part": flood(folder, earlier), "left": left()}


def whole(p):
    """Both parts, start to end, Enter 3 seconds after each question."""
    found = {"seconds_to_page_1": p.until("READY 1", 600)}
    memory = Memory()
    p.until(">>> Press Enter to replay")
    p.enter()
    p.until(">>> Press Enter for part 2")
    p.enter()
    finish(p)
    found.update(peak_memory_gib=memory.stop(), exit_code=p.process.returncode)
    folder = newest()
    with open(f"{folder}/run.json", encoding="utf-8") as f:
        record = json.load(f)
    return {**found, "folder": folder, "seconds": record["seconds"], "ended": record["ended"], "docker_opened_by_demo": record["docker_opened_by_demo"], "on_battery": record["on_battery"],
            "part_2_started_beside_part_1": record["part_2_started_beside_part_1"], "part_1": part_1(folder), "part_2": flood(folder, "two_stage_live_http"), "left": left()}


def step(name):
    print(f"\n{name}", flush=True)
    before = {}
    if name == "docker_closed":
        others = sh("docker", "ps", "--format", "{{.Names}}").split()
        if others:
            raise SystemExit(f"FAIL containers are running, so Docker Desktop is not closed: {others}")
        sh("docker", "desktop", "stop")
        wait_for("Docker to close", lambda: subprocess.run(["docker", "version"], capture_output=True).returncode != 0, 120)
        time.sleep(5)
    if name == "ctrl_c_replay":
        sh("docker", "compose", "up", "-d", "--wait", "kafka")
    if name != "docker_closed":
        before = left()
    p = Presenter(*{"ctrl_c_part_2": ["--part", "2"], "part_3": ["--part", "3"], "old": ["--part", "old"]}.get(name, []))
    if name in ("docker_closed", "after_kill"):
        return {"before": before or "Docker Desktop closed", **whole(p)}
    if name == "part_3":  # the earlier run of this flood was longer, so its counts differ; only its alert is the same
        return {"before": before, **single(p, 3, "two_stage_live_udp")}
    if name == "old":
        return {"before": before, **single(p, "old", "live_alert_demo")}
    if name == "ctrl_c_start":
        p.until("starting the scorer")
        time.sleep(4)
        found = {}
    elif name == "ctrl_c_part_2":
        found = {"seconds_to_page": p.until("READY 2")}
        p.until(">>> Press Enter for part")
        p.enter()
        p.until("ALERT", 420)
        time.sleep(5)
    else:
        found = {"seconds_to_page_1": p.until("READY 1")}
        p.enter()
        time.sleep(40)
    if name == "killed":
        p.process.kill()  # this process only, as if it had crashed
    else:
        p.ctrl_c()
    asked = time.time()
    p.process.wait(120)
    return {"before": before, **found, "exit_code": p.process.returncode, "seconds_to_stop": round(time.time() - asked, 1), "left": left()}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--steps", nargs="+", choices=STEPS, default=STEPS)
    ap.add_argument("--report", default="docs/results/demo_test_two_stage.json")
    args = ap.parse_args()
    report = {"command": "python " + " ".join(["src/demo_test.py", *sys.argv[1:]]), "date": datetime.date.today().isoformat(), "sample_seed": 42, "runs": {}}
    for name in args.steps:
        report["runs"][name] = {"at": f"{datetime.datetime.now():%H:%M:%S}", **step(name)}
        with open(args.report, "w", encoding="utf-8", newline="\n") as f:
            json.dump(report, f, indent=1)
            f.write("\n")
    if "ctrl_c_replay" in args.steps:
        sh("docker", "compose", "stop", "kafka")  # started by this test
    print(f"Saved {args.report}")


if __name__ == "__main__":
    main()
