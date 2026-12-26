"""Write docs/system-config.md: the machine and the versions behind the results.

Run on Windows, not in a container, because a container sees only Docker's share of the laptop. Standard library only:
  python src/system_config.py
Run it after paper_models.py and hdfs_storage.py, whose reports hold the Spark and the Hadoop settings. No computer or user name is read.
"""
import datetime
import json
import subprocess

OUT, REPORT = "docs/system-config.md", "docs/results/paper_models.json"
HDFS_REPORT = "docs/results/hdfs_storage.json"
WINDOWS = """$c = Get-CimInstance Win32_Processor | Select-Object -First 1
$o = Get-CimInstance Win32_OperatingSystem
@{cpu=$c.Name; cores=$c.NumberOfCores; threads=$c.NumberOfLogicalProcessors; os=$o.Caption; build=$o.Version;
  ram=(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory} | ConvertTo-Json"""
INSIDE = """import json, platform, re, subprocess
from importlib.metadata import version
java = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr
names = ["pyspark", "xgboost-cpu", "scikit-learn", "numpy", "pandas", "pyarrow", "confluent-kafka", "matplotlib"]
print(json.dumps({"os": platform.freedesktop_os_release()["PRETTY_NAME"], "python": platform.python_version(),
                  "java": re.search(r'"(.+?)"', java)[1], **{n: version(n) for n in names}}))"""


def sh(*command, stdin=""):
    r = subprocess.run(command, input=stdin, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if r.returncode:
        raise SystemExit(f"FAIL {' '.join(command)[:200]}\n{r.stderr[-2000:]}")
    return r.stdout.strip()


def gib(n):
    return f"{int(n) / 2**30:.1f} GiB"


def table(rows):
    return "\n".join(["| Item | Value |", "|---|---|", *[f"| {k} | {v} |" for k, v in rows]])


def main():
    host = json.loads(sh("powershell", "-NoProfile", "-Command", WINDOWS))
    docker = json.loads(sh("docker", "info", "--format", "{{json .}}"))
    run = ["docker", "compose", "run", "--rm", "-T"]
    inside = json.loads(sh(*run, "spark", "python", "-", stdin=INSIDE).splitlines()[-1])
    kafka = sh(*run, "--no-deps", "--entrypoint", "/opt/kafka/bin/kafka-topics.sh", "kafka", "--version").splitlines()[-1]
    with open(REPORT) as f:
        report = json.load(f)
    with open(HDFS_REPORT) as f:
        stored = json.load(f)["store"]
    hdfs = stored["hdfs"]

    text = f"""# System configuration

Written by `python src/system_config.py` on {datetime.date.today().isoformat()}. Do not edit by hand.
One laptop, one Kafka broker, Spark in local mode: a single-node setup, not a cluster.

## Laptop

{table([("Processor", host["cpu"].strip()), ("Cores / threads", f'{host["cores"]} / {host["threads"]}'),
        ("RAM", gib(host["ram"])), ("Operating system", f'{host["os"]}, version {host["build"]}')])}

## Docker

{table([("Docker Engine", docker["ServerVersion"]), ("Kernel", docker["KernelVersion"]),
        ("Memory limit for all containers", gib(docker["MemTotal"])), ("CPU threads available", docker["NCPU"])])}

## Software in the containers

{table([("Spark (PySpark)", inside["pyspark"]), ("Kafka", kafka.split()[0]), ("Java", inside["java"]),
        ("Python", inside["python"]), ("XGBoost (CPU build)", inside["xgboost-cpu"]),
        ("scikit-learn", inside["scikit-learn"]),
        *[(n, inside[n]) for n in ("numpy", "pandas", "pyarrow", "confluent-kafka", "matplotlib")],
        ("System of the Spark image", inside["os"])])}

## Hadoop storage (T22)

Read from {HDFS_REPORT}. Runs only when started by name; see docker-compose.yml.

{table([("Hadoop (HDFS)", hdfs["version"]), ("Name nodes / data nodes", "1 / 1"),
        ("Heap limit, name node / data node", " / ".join(hdfs[n]["heap_limit"][-1][4:] for n in ("namenode", "datanode"))),
        ("Copies of each block", ", ".join(map(str, stored["copies_of_each_block"]))),
        ("Block size", f'{stored["block_size_bytes"] // 2**20} MiB')])}

## Spark settings of the six-model experiment (T17)

Read from {REPORT}. Everything not listed is Spark's default.

{table([(f"`{k}`", v) for k, v in report["spark_settings"].items()])}

The settings of each model are in the same file, under `model_settings`.
"""
    with open(OUT, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)
    print(text)


if __name__ == "__main__":
    main()
