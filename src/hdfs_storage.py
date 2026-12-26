"""T22: Hadoop storage (HDFS) between preprocessing and training, as in the paper's Fig. 3.

Kafka stopped, nothing else open. Start HDFS, then run the steps in order, each in a process of its own:
  docker compose up -d --wait namenode datanode
  docker compose run --rm spark python src/hdfs_storage.py store    copy data/processed to HDFS as it is, compare checksums
  docker compose run --rm spark python src/hdfs_storage.py read     time reading the training day, 3 rounds
  docker compose run --rm spark python src/hdfs_storage.py train    T17's unseen-day training: local, HDFS, HDFS, local
  docker compose run --rm spark python src/hdfs_storage.py one-thread   only does something if runs of a model differ, see below
  docker compose restart namenode datanode
  docker compose up -d --wait namenode datanode
  docker compose run --rm spark python src/hdfs_storage.py reload   load models back from HDFS, score T20's 20,000 flows
  docker compose stop namenode datanode

Training uses paper_models.run(), the code of T17, unchanged. Only the address of the files differs.
The rule: false alarms and missed attacks of both HDFS runs lie between those of the two local runs, for all six models.
Identical runs of a model can differ in the last digits, because 8 threads finish in another order each time and sums of decimals
depend on the order. A model whose four runs are not equal flow by flow is therefore trained once more from each side with one thread,
on the same 8 partitions. That is a diagnosis: it does not change the verdict of the rule.
"""
import argparse
import datetime
import hashlib
import json
import os
import shutil
import statistics
import sys
import tempfile
import time
import urllib.request

import numpy as np
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F

from paper_models import FEATURES, MODELS, run
from train import feature_key

TRAIN, TEST = "day=01-12", "day=03-11"
ORDER = ["local_1", "hdfs_1", "hdfs_2", "local_2"]
THREADS = 8


def session(threads=THREADS):
    os.environ["HADOOP_USER_NAME"] = "hadoop"  # HDFS lets only its own user write; this container runs as root
    spark = (SparkSession.builder.appName("hdfs_storage").master(f"local[{threads}]")
             .config("spark.driver.memory", "4g").config("spark.sql.shuffle.partitions", "16")
             .config("spark.default.parallelism", THREADS)  # also with one thread: same partitions, same row order
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .config("spark.hadoop.dfs.replication", "1")  # the client chooses the number of copies; its default is 3
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def hadoop(spark, address):
    """The file system behind an address, and the address as Hadoop wants it."""
    path = spark._jvm.org.apache.hadoop.fs.Path(address)
    return path.getFileSystem(spark._jsc.hadoopConfiguration()), path


def upload(spark, source, target):
    """Copy a local folder to HDFS file by file, as it is. An older copy at the same place is replaced."""
    fs, path = hadoop(spark, target)
    fs.delete(path, True)
    fs.mkdirs(path.getParent())
    fs.copyFromLocalFile(False, True, spark._jvm.org.apache.hadoop.fs.Path(os.path.abspath(source)), path)


def download(spark, source, target):
    fs, path = hadoop(spark, source)
    fs.copyToLocalFile(False, path, spark._jvm.org.apache.hadoop.fs.Path(target), True)


def checksums(folder):
    """{relative path: SHA-256}. Hadoop's hidden .crc side files are its own and are left out."""
    found = {}
    for where, _, names in os.walk(folder):
        for name in names:
            if not name.endswith(".crc"):
                path = os.path.join(where, name)
                with open(path, "rb") as f:
                    found[os.path.relpath(path, folder)] = hashlib.sha256(f.read()).hexdigest()
    return found


def row_order(df):
    """For each partition the files in reading order, the number of rows and a checksum over the rows in their order."""
    table = df.select(F.spark_partition_id().alias("part"), F.input_file_name().alias("file"),
                      feature_key(df.columns).alias("row")).toPandas()
    return [{"files": [os.path.basename(f) for f in rows["file"].drop_duplicates()], "rows": len(rows),
             "sha256": hashlib.sha256(rows["row"].to_numpy().tobytes()).hexdigest()}
            for _, rows in table.groupby("part", sort=True)]


def compare(runs, flows):
    """runs: {run: {model: {"fp", "fn"}}}. flows: {run: {model: prediction of every test row, in one order}}."""
    result = {}
    for model in flows[ORDER[0]]:
        counts = {r: [runs[r][model]["fp"], runs[r][model]["fn"]] for r in ORDER}
        low, high = [[f(counts[r][i] for r in ORDER if r.startswith("local")) for i in (0, 1)] for f in (min, max)]
        result[model] = {
            "false_alarms_and_missed": counts,
            "hdfs_inside_local_range": all(low[i] <= counts[r][i] <= high[i]
                                           for r in ORDER if r.startswith("hdfs") for i in (0, 1)),
            "flows_different_from_local_1": {r: int((flows[r][model] != flows["local_1"][model]).sum()) for r in ORDER[1:]}}
    return result


def predictions(models, test, only=MODELS):
    """What the saved models say about every test row, in reading order."""
    return {m: PipelineModel.load(f"{models}/{m}").transform(test).select("prediction").toPandas()["prediction"].to_numpy()
            for m in only}


def preparation_values(models, model):
    """Medians, means and deviations of a saved run. The first and third stage are the same in all its models."""
    stages = PipelineModel.load(f"{models}/{model}").stages
    medians = stages[0].surrogateDF.first()
    return np.array([*[float(v) for v in medians], *stages[2].mean, *stages[2].std])


def jmx(host, bean):
    with urllib.request.urlopen(f"http://{host}/jmx?qry={bean}", timeout=10) as answer:
        return json.load(answer)["beans"][0]


def hdfs_state():
    """What HDFS says about itself: size, copies, memory."""
    names = jmx("namenode:9870", "Hadoop:service=NameNode,name=FSNamesystem")
    info = jmx("namenode:9870", "Hadoop:service=NameNode,name=NameNodeInfo")
    state = {"version": info["SoftwareVersion"], "name_node_started": info["NNStartedTimeInMillis"],
             **{k: names[v] for k, v in {"files_and_folders": "FilesTotal", "blocks": "BlocksTotal",
                                         "missing_blocks": "MissingBlocks", "blocks_short_of_copies": "UnderReplicatedBlocks",
                                         "bytes_used": "CapacityUsed"}.items()}}
    for host in ("namenode:9870", "datanode:9864"):
        node = host.split(":")[0]
        flags = jmx(host, "java.lang:type=Runtime")["InputArguments"]
        state[node] = {"heap_limit": [f for f in flags if f.startswith("-Xmx")],
                       "heap_used_mb": round(jmx(host, "java.lang:type=Memory")["HeapMemoryUsage"]["used"] / 2**20)}
    return state


def store(args):
    spark, target = session(), f"{args.hdfs}/processed"
    start = time.perf_counter()
    upload(spark, args.data, target)
    seconds = round(time.perf_counter() - start, 2)
    with tempfile.TemporaryDirectory() as work:
        download(spark, target, f"{work}/back")
        local, back = checksums(args.data), checksums(f"{work}/back")
    different = sorted(k for k in local.keys() | back.keys() if local.get(k) != back.get(k))
    fs, _ = hadoop(spark, target)
    copies, sizes = set(), []
    for name in local:
        status = fs.getFileStatus(hadoop(spark, f"{target}/{name}")[1])
        copies.add(status.getReplication())
        sizes.append(status.getLen())
    if different:
        raise SystemExit(f"FAIL {len(different)} files differ: {different[:5]}")
    for model in MODELS:
        upload(spark, f"{args.t17_models}/{model}", f"{args.hdfs}/models/t17/{model}")
    result = {"files": len(local), "parquet_files": sum(n.endswith(".parquet") for n in local), "bytes": sum(sizes),
              "largest_file_bytes": max(sizes), "block_size_bytes": fs.getDefaultBlockSize(hadoop(spark, target)[1]),
              "files_with_another_checksum": 0, "copies_of_each_block": sorted(copies),
              "upload_seconds": seconds, "hdfs": hdfs_state()}
    spark.stop()
    return result


def read(args):
    """The training day, the 20 features and the label, from files to cached rows, counted."""
    spark = session()
    with tempfile.TemporaryDirectory() as work:
        shutil.copytree(f"{args.data}/{TRAIN}", f"{work}/{TRAIN}")
        places = {"container_disk": f"file://{work}/{TRAIN}", "hdfs": f"{args.hdfs}/processed/{TRAIN}",
                  "project_folder": f"file://{os.path.abspath(args.data)}/{TRAIN}"}

        def once(place):
            start = time.perf_counter()
            rows = spark.read.parquet(places[place]).select(*FEATURES, "is_attack").cache()
            n = rows.count()
            seconds = round(time.perf_counter() - start, 3)
            rows.unpersist(blocking=True)
            return seconds, n

        result = {"rows": None, "warm_up_seconds": {p: once(p)[0] for p in places}, "seconds": {p: [] for p in places}}
        for number in range(3):
            for place in (list(places) if number % 2 == 0 else list(places)[::-1]):
                seconds, result["rows"] = once(place)
                result["seconds"][place].append(seconds)
    result["median_seconds"] = {p: statistics.median(s) for p, s in result["seconds"].items()}
    spark.stop()
    return result


def one_run(spark, args, name, only=MODELS):
    """Train from local files or from HDFS, by the first word of the name, and save on the same side."""
    side = name.split("_")[0]
    data, models = (args.data, args.models) if side == "local" else (f"{args.hdfs}/processed", f"{args.hdfs}/models/t22")
    train_rows, test_rows = [spark.read.parquet(f"{data}/{day}") for day in (TRAIN, TEST)]
    print(f"\n{name}: {data} -> {models}/{name}", flush=True)
    report = run(train_rows, test_rows, FEATURES, args.seed, f"{models}/{name}", only)
    test_rows = test_rows.select(*FEATURES).cache()
    found = predictions(f"{models}/{name}", test_rows, only)
    test_rows.unpersist()
    return report["results"], found, preparation_values(f"{models}/{name}", only[-1])


def train(args):
    places = {"local": args.data, "hdfs": f"{args.hdfs}/processed"}
    spark, result, flows = session(), {"seed": args.seed, "row_order": {}}, {}
    for day in (TRAIN, TEST):
        order = {side: row_order(spark.read.parquet(f"{place}/{day}").select(*FEATURES, "is_attack"))
                 for side, place in places.items()}
        result["row_order"][day] = {"same": order["local"] == order["hdfs"], "partitions": len(order["local"]),
                                    "rows": sum(p["rows"] for p in order["local"]),
                                    "sha256_of_each_partition": {s: [p["sha256"] for p in o] for s, o in order.items()}}
        print(day, "same files, same rows, same order:", result["row_order"][day]["same"], flush=True)
    if not result["row_order"][TEST]["same"]:
        raise SystemExit("FAIL the test rows come in another order, so predictions cannot be compared flow by flow")
    result["runs"], values = {}, {}
    for name in ORDER:
        result["runs"][name], flows[name], values[name] = one_run(spark, args, name)
    first = values["local_1"]
    result["largest_relative_difference_in_medians_and_scaling"] = {
        n: float(np.max(np.abs(v - first) / np.maximum(np.abs(first), 1e-300))) for n, v in values.items() if n != "local_1"}
    result["models"] = compare(result["runs"], flows)
    result["passes"] = all(m["hdfs_inside_local_range"] for m in result["models"].values())
    with open(args.t17_report) as f:
        old = json.load(f)["runs"]["unseen_day"]["results"]
    result["t17_false_alarms_and_missed"] = {m: [old[m]["fp"], old[m]["fn"]] for m in MODELS}
    result["hdfs"] = hdfs_state()
    spark.stop()
    print(json.dumps({"models": result["models"], "passes": result["passes"]}, indent=1))
    return result


def one_thread(args):
    """With one thread the order of every sum is fixed, so local and HDFS must agree exactly if only that order made runs differ."""
    if args.only is None:
        with open(args.report) as f:
            args.only = [m for m, v in json.load(f)["train"]["models"].items() if any(v["flows_different_from_local_1"].values())]
    result = {"models": args.only}
    if args.only:
        spark, flows, values, result["runs"] = session(threads=1), {}, {}, {}
        for name in ("local_one_thread", "hdfs_one_thread"):
            found, flows[name], values[name] = one_run(spark, args, name, args.only)
            result["runs"][name] = {m: found[m] for m in args.only}
        first, second = flows.values()
        result["flows_different"] = {m: int((first[m] != second[m]).sum()) for m in args.only}
        result["same_medians_and_scaling"] = bool(np.array_equal(*values.values()))
        spark.stop()
    return result


def reload(args):
    """In a new process and after a restart of HDFS. T20's answers came from the T17 models, so their copy must repeat them exactly."""
    spark = session()
    with open(f"{args.sample}/batch.jsonl", encoding="utf-8") as f:
        batch = {flow: answer for flow, _, answer in map(json.loads, f)}
    rows = spark.read.parquet(f"{args.sample}/sample").select(*FEATURES, "replay_id").cache()
    ids = rows.select("replay_id").toPandas()["replay_id"]
    folders = {"t17_from_hdfs": f"{args.hdfs}/models/t17", "hdfs_1_from_hdfs": f"{args.hdfs}/models/t22/hdfs_1",
               "local_1_from_disk": f"{args.models}/local_1"}
    found = {name: predictions(folder, rows) for name, folder in folders.items()}
    t20 = {m: np.array([batch[i][m] for i in ids]) for m in MODELS}
    result = {"flows": len(ids), "flows_different": {
        "T17 models from HDFS against T20's answers": {m: int((found["t17_from_hdfs"][m] != t20[m]).sum()) for m in MODELS},
        "models trained from HDFS against trained from local files":
            {m: int((found["hdfs_1_from_hdfs"][m] != found["local_1_from_disk"][m]).sum()) for m in MODELS}},
        "hdfs": hdfs_state()}
    spark.stop()
    return result


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=["store", "read", "train", "one-thread", "reload"])
    ap.add_argument("--data", default="data/processed")
    ap.add_argument("--hdfs", default="hdfs://namenode:9000/ddos")
    ap.add_argument("--models", default="data/models/hdfs_check", help="folder for the models trained from local files")
    ap.add_argument("--t17-models", default="data/models/paper/unseen_day")
    ap.add_argument("--t17-report", default="docs/results/paper_models.json")
    ap.add_argument("--sample", default="data/with_without")
    ap.add_argument("--report", default="docs/results/hdfs_storage.json")
    ap.add_argument("--only", nargs="+", choices=MODELS, help="one-thread: these models instead of those whose runs differ")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    start = time.perf_counter()
    result = {"store": store, "read": read, "train": train, "one-thread": one_thread, "reload": reload}[args.step](args)
    report = {}
    if os.path.exists(args.report):
        with open(args.report) as f:
            report = json.load(f)
    report[args.step] = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
                         "minutes": round((time.perf_counter() - start) / 60, 1), **result}
    with open(args.report, "w") as f:
        json.dump(report, f, indent=1)
        f.write("\n")
    print(json.dumps({k: v for k, v in report[args.step].items() if k not in ("runs", "row_order", "models")}, indent=1))
    print(f"Saved {args.report}")


if __name__ == "__main__":
    main()
