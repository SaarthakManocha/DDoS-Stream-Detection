"""T19, T31: the complete live system with one command. Run on Windows in the project folder, standard library only.

  python demo.py            both parts, one after the other
  python demo.py --part 1   detection, risk levels and simulated response
  python demo.py --part 2   the two-stage detector sees a flood of web requests, 10 minutes
  python demo.py --part 3   the same detector and a flood of few, very heavy flows, 4.5 minutes; only shown when asked for
  python demo.py --part old the older rule that counts flows per address, 4 minutes; only shown when asked for
  python demo.py --check    only checks, starts nothing

Every container it starts carries the label ddos-demo, and it removes only those. It stops Kafka only if it started it. Docker Desktop
stays open, also if this script opened it: closing it would stop the containers of other projects.
No attack traffic is made: recorded flows are replayed, and nothing is blocked.
"""
import argparse
import ctypes
import datetime
import json
import os
import queue
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
import webbrowser

STARTED = time.time()
LABEL = "ddos-demo"  # name prefix and label key
FOLDER = "data/demo"
FLOWS, RATE = 20000, 200
HOURS = str(4 * 3600)  # the pages stay up while the presenter talks
MODEL, RESPONSE, SAMPLE, ALERT, LIVE, TABLES = "data/models/paper/unseen_day/random_forest", "data/models/response", "data/with_without/sample", "data/live_alert", \
    "data/two_stage_live", "data/two_stage/20-02"


def flood_files(flood):
    """What the two-stage detector needs: the recorded flows, and the offline tables it is compared with at the end."""
    return {**{f"{TABLES}/{name}": "src/two_stage.py count" for name in ("targets/_SUCCESS", "sources/_SUCCESS", "attacks/_SUCCESS", "periods.json")},
            **{f"{LIVE}/{name}": "src/two_stage_replay.py --prepare" for name in ("calm.parquet", f"{flood}/flows.parquet", f"{flood}/facts.json")}}


NEEDED = {  # file or folder: the command that makes it
    1: {f"{MODEL}/metadata": "src/paper_models.py", f"{RESPONSE}/types.json": "src/train_types.py", f"{RESPONSE}/type_model": "src/train_types.py",
        f"{SAMPLE}/_SUCCESS": "src/prepare_comparison.py"},
    2: flood_files("http"), 3: flood_files("udp"),
    "old": {f"{ALERT}/{name}": "src/prepare_alert.py" for name in ("baseline.json", "offline.parquet", "flows.parquet")}}
PORTS = {1: 8050, 2: 8051, 3: 8051, "old": 8051}
TWO_STAGE = ("src/two_stage_live.py", "src/two_stage_replay.py")
FLOODS = {  # every part with a flood alert: its two programs, their options, and what the presenter reads before it starts
    2: {"programs": TWO_STAGE, "both": ["--flood", "http"], "replay": [], "length": "10 minutes", "text": """
PART 2: a flood of web requests, found without a trained model.
  What happens   10 minutes of recorded traffic of another network are replayed at real speed. For almost 4 minutes all is calm.
                 Then ten computers start to flood one web server. The alert comes about 20 seconds after that, 4 minutes and 17 seconds after Enter.
  Look at        1. normal, now and limit, left of the chart. Use the calm minutes to explain them.
                 2. the coloured band at the top: it turns red at the alert and says how many times above normal it is.
                 3. the tab "Who sends it": the senders, and the simulated block. Keys 1 to 4 also open the tabs.
  To stop early  Ctrl+C, at any time. Only the comparison at the end is then missing."""},
    3: {"programs": TWO_STAGE, "both": ["--flood", "udp"], "replay": ["--start", "13:13:30", "--end", "13:18:00"], "length": "4 and a half minutes", "text": """
PART 3: a flood of few connections with very many packets. Counting connections alone does not see it.
  What happens   4 and a half minutes of recorded traffic at real speed. The flood starts after 47 seconds, but nothing shows yet.
                 The alert comes about 3 minutes after Enter: a connection is counted when it ends, and the first ones of this flood last 2 minutes.
  Look at        1. normal, now and limit at the alert: it counts packets now, and they are far above the limit.
                 2. the tab "Who sends it": very few flows, very many packets.
                 3. the time in the red band: how long the alert took, and why this is the weak point of working with finished flows.
  To stop early  Ctrl+C, at any time. Only the comparison at the end is then missing."""},
    "old": {"programs": ("src/live_alert.py", "src/replay_crowd.py"), "both": [], "replay": [], "length": "4 minutes", "text": """
PART OLD: the older rule, which only counts flows per address. The two-stage detector of part 2 has replaced it.
  What happens   4 minutes of recorded traffic at real speed. The flood starts almost 2 minutes in; the alert comes about 20 seconds later.
  Look at        the alert at the top, and the address it names."""}}
PART_1 = f"""
PART 1: a trained model judges every recorded connection (a "flow") as it arrives.
  What happens   {FLOWS:,} recorded flows, {RATE} a second, go through Kafka to Spark. It takes about 2 minutes.
  Look at        1. the first view: how many flows are called an attack, and how many of these verdicts are wrong.
                 2. the tab "Response": almost all of the attack comes from one address, and one simulated block stops most of it.
  Nothing is attacked and nothing is blocked."""
MEMORY = {1: 4.5, 2: 3.0, 3: 3.0, "old": 3.0}  # GiB that must be free inside Docker for Kafka and one part; measured peaks: 4.2 and 2.6
SECOND = 2.5  # GiB that must be free to start part 2 while the page of part 1 is still up; measured: 2.1
OTHER = """not part of this command, each started by itself (see "Run it" in README.md):
  training of the paper's models   docker compose run --rm spark python src/paper_models.py
  Hadoop storage                   docker compose up -d --wait namenode datanode
                                   docker compose run --rm spark python src/hdfs_storage.py store
  speed test, about three hours    python src/speed_test.py"""


class Problem(Exception):
    """Something the presenter has to know, in one plain sentence."""


def say(text=""):
    print(text, flush=True)


def run(*command, timeout=60, check=True):
    """Run a command and return its output. Ctrl+C reaches this script only, so that a container is never half started without being noticed."""
    with tempfile.TemporaryFile() as out:
        p = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=out, stderr=subprocess.STDOUT,
                             creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0))
        end = time.time() + timeout
        try:
            while p.poll() is None:
                if time.time() > end:
                    p.kill()
                    raise Problem(f"No answer within {timeout} s from: {' '.join(command)}")
                time.sleep(0.05)
        except KeyboardInterrupt:
            try:
                p.wait(20)
            except subprocess.TimeoutExpired:
                p.kill()
            raise
        out.seek(0)
        text = out.read().decode("utf-8", "replace")
    if check and p.returncode:
        raise Problem(f"This command failed: {' '.join(command)}\n{text[-1500:]}")
    return text if check else (p.returncode, text)


# ---------------------------------------------------------------- checks

def gib(text):
    """'512.3MiB' -> 0.5003 (docker stats)"""
    number, unit = re.fullmatch(r"([\d.]+)\s*([KMGT]?i?B)", text.strip()).groups()
    return float(number) * {"B": 1, "KiB": 2**10, "kB": 1e3, "KB": 1e3, "MiB": 2**20, "MB": 1e6, "GiB": 2**30, "GB": 1e9, "TiB": 2**40, "TB": 1e12}[unit] / 2**30


def missing(parts, folder="."):
    """[(what is missing, the script that makes it)]"""
    return [(path, script) for part in parts for path, script in NEEDED[part].items() if not os.path.exists(os.path.join(folder, path))]


def port_free(port):
    with socket.socket() as s:
        if hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            s.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        try:
            s.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


def docker_runs():
    try:
        return run("docker", "version", "--format", "{{.Server.Version}}", timeout=30, check=False)[0] == 0
    except Problem:
        return False


def start_docker():
    say("Docker Desktop is closed. Starting it, this takes a minute or so ...")
    quiet = {"stdin": subprocess.DEVNULL, "stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
    if run("docker", "desktop", "version", timeout=30, check=False)[0] == 0:
        subprocess.Popen(["docker", "desktop", "start"], **quiet)
    else:  # older versions have no such command
        program = os.path.join(os.path.dirname(shutil.which("docker")), "..", "..", "Docker Desktop.exe")
        if not os.path.exists(program):
            raise Problem("Docker Desktop is closed and could not be found. Open it by hand and start again.")
        subprocess.Popen([program], **quiet)
    end = time.time() + 240
    while not docker_runs():
        if time.time() > end:
            raise Problem("Docker Desktop did not start within 4 minutes. Open it by hand and start again.")
        time.sleep(1)


def own_containers():
    return run("docker", "ps", "-aq", "--filter", f"label={LABEL}").split()


def running():
    """{name: published ports} of every running container."""
    return dict(line.split("\t") for line in run("docker", "ps", "--format", "{{.Names}}\t{{.Ports}}").splitlines())


def free_memory():
    """GiB of Docker's memory that no container uses."""
    total = int(run("docker", "info", "--format", "{{.MemTotal}}")) / 2**30
    return total - sum(gib(line.split("/")[0]) for line in run("docker", "stats", "--no-stream", "--format", "{{.MemUsage}}").splitlines() if line.strip()[:1].isdigit())


def windows_memory():
    """GiB of memory that Windows has left, or None on another system."""
    if not hasattr(ctypes, "windll"):
        return None

    class Status(ctypes.Structure):
        _fields_ = [("length", ctypes.c_ulong), ("load", ctypes.c_ulong)] + [(n, ctypes.c_ulonglong) for n in (
            "total", "available", "total_page", "available_page", "total_virtual", "available_virtual", "extended")]
    status = Status(length=ctypes.sizeof(Status))
    ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status))
    return status.available / 2**30


def keep_awake(on):
    """No sleep and no dark screen while the presenter talks. Closing the lid still sends the laptop to sleep."""
    if hasattr(ctypes, "windll"):
        ctypes.windll.kernel32.SetThreadExecutionState(0x80000003 if on else 0x80000000)


def on_battery():
    if not hasattr(ctypes, "windll"):
        return False
    status = (ctypes.c_ubyte * 12)()  # first byte: 0 battery, 1 mains, 255 unknown
    return bool(ctypes.windll.kernel32.GetSystemPowerStatus(status)) and status[0] == 0


def kafka_container():
    """(id, start time) of this project's Kafka, or (None, None) if it is not running."""
    found = run("docker", "compose", "ps", "-q", "--status", "running", "kafka").split()
    return (found[0], run("docker", "inspect", "-f", "{{.State.StartedAt}}", found[0]).strip()) if found else (None, None)


def check(parts, leftovers=()):
    """Returns (problems, notes). A problem stops the start, a note does not. Docker must run already."""
    problems, notes = [], []
    code, _ = run("docker", "compose", "version", check=False)
    if code:
        return ["Docker Compose is missing. Update Docker Desktop."], notes
    for image in run("docker", "compose", "config", "--images").split():
        if run("docker", "image", "inspect", image, check=False)[0]:
            how = "docker compose build" if "kafka" not in image else "docker compose pull kafka"
            problems.append(f"The image {image} is missing. Run once, with internet: {how}")
    for path, script in missing(parts):
        problems.append(f"{path} is missing. It is made by: docker compose run --rm spark python {script}")
    here, kafka = running(), kafka_container()[0]
    kafka_name = run("docker", "inspect", "-f", "{{.Name}}", kafka).strip().lstrip("/") if kafka else None
    own = {n for n in here if n.startswith(f"{LABEL}-")}
    for port in [PORTS[p] for p in parts] + ([] if kafka else [29092]):
        if not port_free(port):
            holder = next((n for n, ports in here.items() if f":{port}->" in ports), None)
            if holder in own:
                continue  # left by a crashed demo; the start removes it
            problems.append(f"Port {port} is used by {f'the container {holder}' if holder else 'another program'}. Close that first; this script does not stop it.")
    others = sorted(set(here) - own - {kafka_name})
    if others:
        notes.append(f"Also running, and left alone: {', '.join(others)}. They use memory and processor time.")
    if leftovers:
        notes.append(f"{len(leftovers)} containers of an earlier demo are left. The next start removes them.")
    need, free = max(MEMORY[p] for p in parts), free_memory()
    if free < need and not own:
        problems.append(f"Docker has only {free:.1f} GB of memory left, and {need} GB are needed. Stop other containers"
                        f"{' (' + ', '.join(others) + ')' if others else ''} or give Docker more memory.")
    if on_battery():
        notes.append("The laptop runs on its battery. Plug it in: Windows may slow it down.")
    left = windows_memory()
    if left is not None and left < 2:
        notes.append(f"Windows has only {left:.1f} GB of memory left. Close other programs, or the demo may be slow.")
    return problems, notes


# ---------------------------------------------------------------- the demo

class Lock:
    """Held while a demo runs. Windows frees it when the process ends, however it ends, so it tells a crashed demo from a running one."""

    def __init__(self):
        os.makedirs(FOLDER, exist_ok=True)
        self.file = open(f"{FOLDER}/lock", "a+")

    def take(self):
        import msvcrt
        self.file.seek(0)
        try:
            msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            return False
        return True


class Keys:
    """Enter, read in the background, so that a stopped container is noticed while waiting."""

    def __init__(self):
        self.typed = queue.Queue()
        threading.Thread(target=self.read, daemon=True).start()

    def read(self):
        while True:
            try:
                data = os.read(0, 1024)
            except OSError:
                data = b""
            if data:
                self.typed.put(b"\n" in data)
            elif os.isatty(0):  # Ctrl+C also ends a read; the main thread handles that
                time.sleep(0.5)
            else:
                return self.typed.put(None)

    def enter(self, text, alive):
        while not self.typed.empty():
            if self.typed.get() is None:  # keys pressed before the question do not count
                raise KeyboardInterrupt
        say(f"\n>>> {text}")
        while True:
            try:
                key = self.typed.get(timeout=0.3)
            except queue.Empty:
                alive()
                continue
            if key is None:
                raise KeyboardInterrupt
            if key:
                return


class Demo:
    def __init__(self, parts, browser):
        self.parts, self.browser, self.keys, self.up = parts, browser, Keys(), []
        self.folder = f"{FOLDER}/{datetime.datetime.now():%Y%m%d-%H%M%S}"
        os.makedirs(self.folder)
        self.record = {"date": f"{datetime.datetime.now():%Y-%m-%d %H:%M:%S}", "command": "python " + " ".join(sys.argv), "parts": parts, "seconds": {}}
        self.state = f"{FOLDER}/kafka.json"  # outlives a crash: says whether Kafka is ours to stop
        self.kafka_ours = False

    def note(self, what, since=STARTED):
        self.record["seconds"][what] = round(time.time() - since, 1)
        self.save()

    def save(self, **more):
        self.record.update(more)
        with open(f"{self.folder}/run.json", "w", encoding="utf-8") as f:
            json.dump(self.record, f, indent=1)

    def remember_kafka(self, value):
        with open(self.state, "w") as f:
            json.dump({"kafka": value}, f)

    def start_kafka(self):
        container, began = kafka_container()
        try:
            with open(self.state) as f:
                before = json.load(f)["kafka"]
        except (OSError, ValueError, KeyError):
            before = None
        self.kafka_ours = not container or before in ("starting", began)
        if not container:
            self.remember_kafka("starting")  # before the start, so that a crash in the middle is known afterwards
        say("Starting Kafka ..." if not container else "Kafka is running already.")
        run("docker", "compose", "up", "-d", "--wait", "kafka", timeout=180)
        if self.kafka_ours:
            self.remember_kafka(kafka_container()[1])
        self.save(kafka_started_by_demo=self.kafka_ours)

    def start(self, name, script, *options, port=None):
        name = f"{LABEL}-{name}"
        self.up.append(name)
        run("docker", "compose", "run", "-d", "--no-deps", "--name", name, "--label", f"{LABEL}=1",
            *(["-p", f"127.0.0.1:{port}:8050"] if port else []), "spark", "python", "-W", "ignore", script, *options)
        return name

    def alive(self, *names):
        for name in names:
            if run("docker", "inspect", "-f", "{{.State.Running}}", name).strip() != "true":
                raise Problem(f"{name} stopped by itself. Its last lines:\n{run('docker', 'logs', '--tail', '15', name)}")

    def wait_for(self, name, word, limit=240):
        end = time.time() + limit
        while word not in run("docker", "logs", name):
            self.alive(name)
            if time.time() > end:
                raise Problem(f"{name} was not ready within {limit} s. Its last lines:\n{run('docker', 'logs', '--tail', '15', name)}")
            time.sleep(0.3)

    def signal(self, name):
        path = f"{self.folder}/{name}"
        with open(path, "w"):
            pass
        return path

    def page(self, part):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{PORTS[part]}/state", timeout=10) as answer:
                return json.load(answer)
        except OSError:  # the program behind the page is gone, or the laptop was busy for a moment
            self.alive(f"{LABEL}-{'scorer' if part == 1 else 'alert'}")
            return None

    def open_page(self, part):
        url = f"http://localhost:{PORTS[part]}"
        say(f"Page: {url}")
        if self.browser:
            webbrowser.open(url)

    def wait_for_replay(self, name, part, progress):
        """Follow the page's own numbers until everything sent is on the page."""
        shown = 0
        while True:
            ended = run("docker", "inspect", "-f", "{{.State.Running}} {{.State.ExitCode}}", name).split()
            if ended[0] == "false" and ended[1] != "0":
                raise Problem(f"The replay failed:\n{run('docker', 'logs', '--tail', '15', name)}")
            state = self.page(part)
            if state is None:
                time.sleep(0.5)
                continue
            done, text = progress(state)
            if done and ended[0] == "false":
                return state
            if time.time() - shown > 10:
                shown = time.time()
                say(f"  {text}")
            time.sleep(0.5)

    # ---- part 1

    def prepare_1(self):
        say("Part 1: starting the scorer and warming it up ...")
        self.start("scorer", "src/stream_score.py", "--topic", "demo-flows", "--model", MODEL, "--response", RESPONSE, "--response-log", f"{self.folder}/responses.jsonl",
                   "--warm-up", SAMPLE, "--wait", HOURS, "--idle", HOURS, "--stop-file", f"{self.folder}/stop-1", port=PORTS[1])
        self.start("replay-1", "src/replay.py", "--topic", "demo-flows", "--data", SAMPLE, "--rows", str(FLOWS), "--rate", str(RATE),
                   "--go-file", f"{self.folder}/go-1", "--sent-log", f"{self.folder}/sent.txt")
        self.wait_for(f"{LABEL}-scorer", "READY")
        self.wait_for(f"{LABEL}-replay-1", "LOADED")
        self.note("command_to_page_1_ready")

    def show_1(self):
        self.open_page(1)
        say("READY 1")
        say(PART_1)
        self.keys.enter("Press Enter to replay the flows.", lambda: self.alive(f"{LABEL}-scorer", f"{LABEL}-replay-1"))
        pressed = time.time()
        self.signal("go-1")
        while not (self.page(1) or {"scored": 0})["scored"]:
            self.alive(f"{LABEL}-scorer")
            time.sleep(0.1)
        self.note("enter_to_first_scored_flow", pressed)
        s = self.wait_for_replay(f"{LABEL}-replay-1", 1, lambda s: (s["scored"] >= FLOWS, f"{s['scored']:,} of {FLOWS:,} scored, {s['missed']} missed, {s['false_alarms']} false alarms"))
        self.note("enter_to_all_scored", pressed)
        self.save(part_1={k: s[k] for k in ("scored", "attacks", "flagged", "missed", "false_alarms", "latency_median", "latency_max", "warm_up", "response")})
        say(f"Part 1 done: {s['scored']:,} flows scored, {s['missed']} attacks missed, {s['false_alarms']} false alarms.\nThe page stays up. The replay is over, nothing more arrives.")

    def end_1(self):
        self.end("scorer", "stop-1")

    def end(self, name, stop):
        """Let a program write its summary and stop by itself."""
        self.signal(stop)
        limit = time.time() + 120  # the comparison with the offline run reads a whole day
        while run("docker", "inspect", "-f", "{{.State.Running}}", f"{LABEL}-{name}").strip() == "true" and time.time() < limit:
            time.sleep(0.3)

    # ---- the parts with a flood alert

    def prepare_flood(self, part):
        flood = FLOODS[part]
        counter, replay = flood["programs"]
        topic = ["--topic", f"demo-alert-{part}", *flood["both"]]
        self.start("alert", counter, *topic, "--wait", HOURS, "--idle", HOURS, "--stop-file", f"{self.folder}/stop-{part}",
                   "--report", f"{self.folder}/alert.json", port=PORTS[part])
        self.start(f"replay-{part}", replay, *topic, *flood["replay"], "--go-file", f"{self.folder}/go-{part}")

    def flood_ready(self, part):
        self.wait_for(f"{LABEL}-alert", "READY")
        self.wait_for(f"{LABEL}-replay-{part}", "LOADED")

    def show_flood(self, part, first):
        """first: nothing else is on the screen yet, so the page opens before the question."""
        both = [f"{LABEL}-alert", f"{LABEL}-replay-{part}"]
        beside = first or free_memory() >= SECOND  # else the page of part 1 has to close before this part can start
        if beside:
            say(f"Part {part}: starting the detector ..." if first else f"Getting part {part} ready in the background, about half a minute ...")
            self.prepare_flood(part)
            self.flood_ready(part)
        if first:
            self.note(f"command_to_page_{part}_ready")
            self.open_page(part)
        else:
            self.save(part_2_started_beside_part_1=beside)
        say(f"READY {part}")
        say(FLOODS[part]["text"])
        self.keys.enter(f"Press Enter for part {part}: {FLOODS[part]['length']} of recorded traffic{'' if first else '. Its page opens by itself'}.",
                        lambda: self.alive(*(both if beside else [f"{LABEL}-scorer"])))
        pressed = time.time()
        if not beside:
            say(f"Part {part}: starting the detector, about half a minute ...")
            self.end_1()
            self.prepare_flood(part)
            self.flood_ready(part)
        if not first:
            self.open_page(part)
        self.signal(f"go-{part}")
        self.note(f"enter_to_replay_{part}", pressed)
        if not first and beside:
            self.end_1()
        alerted = []

        def progress(s):
            if s["alert"] and not alerted:
                alerted.append(1)
                a = s["alert"]
                say(f"  ALERT: {a['address']}, {a['flows']:,.0f} flows{' with {:,.0f} packets'.format(a['packets']) if 'packets' in a else ''} from {a['from']} to {a['to']}, "
                    f"raised {a['seconds_after_first_attack']} s after the first attack flow. The replay goes on.")
            return bool(s["latest"] and s["replay"] and s["latest"]["to"] == s["replay"]["end"]), \
                f"recording time {s['replay']['clock']}, {'flood found' if alerted else 'no alert yet'}" if s["replay"] else "waiting for the first full window"
        self.wait_for_replay(both[1], part, progress)
        say(f"Part {part} done. The page stays up.")

    def end_flood(self, part):
        self.end("alert", f"stop-{part}")
        try:
            with open(f"{self.folder}/alert.json") as f:
                same = json.load(f)["compared_with_offline"]
            say(f"Part {part} compared with the offline run: {same['alerts_live']} alerts live, {same['alerts_offline']} offline, "
                f"{'every count is the same' if same['identical'] else 'BUT THE COUNTS DIFFER'}.")
        except OSError:
            say(f"Part {part} wrote no comparison with the offline run; see its log.")

    def show(self):
        self.start_kafka()
        self.note("command_to_kafka_ready")
        if 1 in self.parts:
            self.prepare_1()
            self.show_1()
        last = self.parts[-1]
        if last != 1:
            self.show_flood(last, first=1 not in self.parts)
        self.keys.enter("Press Enter to end the demo. Everything it started is stopped. An open page then keeps its last numbers; do not reload it.",
                        lambda: self.alive(f"{LABEL}-{'scorer' if last == 1 else 'alert'}"))
        self.end_1() if last == 1 else self.end_flood(last)

    def close(self):
        """Remove what this demo started, and nothing else."""
        say("\nStopping what the demo started ...")
        for name in self.up:
            code, text = run("docker", "logs", name, check=False)
            if not code:
                with open(f"{self.folder}/{name}.log", "w", encoding="utf-8") as f:
                    f.write(text)
        remove_own()
        if self.kafka_ours:
            run("docker", "compose", "stop", "kafka", timeout=90)
            os.remove(self.state)
        say("Stopped. Docker Desktop stays open." if self.kafka_ours else "Stopped. Kafka was running before and still runs. Docker Desktop stays open.")


def remove_own():
    while names := own_containers():  # asked again, because a container may appear late
        run("docker", "rm", "-f", *names, check=False)
        time.sleep(0.5)


def main():
    ap = argparse.ArgumentParser(description="Starts the complete live system: recorded flows, Kafka, Spark, live pages. Nothing is attacked or blocked.",
                                 epilog=OTHER, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--part", type=lambda x: int(x) if x.isdigit() else x, choices=(1, 2, 3, "old"),
                    help="1: detection, risk and simulated response; 2: two-stage detector, flood of web requests; 3: the same, flood of heavy flows; "
                         "old: the older rule that counts flows. Default: 1, then 2")
    ap.add_argument("--check", action="store_true", help="only check whether the demo can start; starts nothing")
    ap.add_argument("--no-browser", action="store_true", help="print the address of a page, but do not open it")
    args = ap.parse_args()
    os.chdir(os.path.dirname(os.path.abspath(__file__)))
    parts = [args.part] if args.part else [1, 2]
    if not shutil.which("docker"):
        raise Problem("Docker is not installed, or its folder is not in PATH. Install Docker Desktop.")
    lock = Lock()
    if not lock.take():
        raise Problem("A demo is running already in another window. End that one first.")
    opened = not docker_runs()
    if opened and args.check:
        for path, script in missing(parts):
            say(f"PROBLEM  {path} is missing. It is made by: docker compose run --rm spark python {script}")
        raise Problem("Docker Desktop is closed. The demo would start it. The other checks need it open.")
    if opened:
        start_docker()
    if not args.check:
        remove_own()  # left by a demo that was killed
    problems, notes = check(parts, own_containers())
    for text in notes:
        say(f"NOTE  {text}")
    for text in problems:
        say(f"PROBLEM  {text}")
    if problems:
        raise Problem("The demo cannot start. See above.")
    say("Checks passed.")
    if args.check:
        return
    demo = Demo(parts, not args.no_browser)
    demo.save(docker_opened_by_demo=opened)
    demo.note("command_to_checks_passed")
    demo.save(on_battery=on_battery())
    ended = "error"
    try:
        keep_awake(True)
        demo.show()
        ended = "normal"
    except KeyboardInterrupt:
        ended = "ctrl+c"
        say("\nStopped by hand.")
    finally:
        signal.signal(signal.SIGINT, signal.SIG_IGN)  # a second Ctrl+C must not interrupt the clean-up
        demo.save(ended=ended)
        demo.close()
        keep_awake(False)


if __name__ == "__main__":
    try:
        main()
    except Problem as e:
        sys.exit(f"\n{e}")
    except KeyboardInterrupt:
        sys.exit("\nStopped by hand. Nothing was left running.")
