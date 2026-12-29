"""T25, the parts that run in the container: a scorer whose tasks write the results themselves. src/fast_test.py starts all of them.

The model, the flows and the answers are those of T10. Only the way out is new: stream_score.py collects every result in one Python process,
here each Spark task writes its own results (flow ID, prediction, send time) to a second Kafka topic and Python never sees them.
This is an improvement of the system, not of the algorithm. The live demo does not use it, because its page needs the results in Python.

  score     the new scorer. Starts `read` beside itself
  read      a simple reader of the results, as a page would need one: notes when each result has reached it
  analyse   one run of any variant: lost, repeated and different flows, then its speed, its delay or the account of a crash
  clean     deletes test topics (fast-...) that a stopped run left in Kafka
  figure    the chart, from the report
"""
import argparse
import json
import os
import re
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request

import numpy as np

import speed_tools as tools

RESULTS = "-results"  # name of the second topic: the first one's with this behind it
LATER = 100000  # side line: speed after this many flows, the first point where batches of 20,000 and of 50,000 both end


# --- pure functions, tested on made-up numbers

def account(number, prediction, rows, expected):
    """number: flow number of every result, repeats included. expected: the batch answer of flow 0, 1, 2, ..."""
    number, prediction = np.asarray(number), np.asarray(prediction)
    known = (number >= 0) & (number < rows)
    once, first = np.unique(number[known], return_index=True)
    kept = np.full(rows, -1)
    kept[once] = prediction[known][first]
    return {"results": len(number), "scored_once": len(once), "lost": rows - len(once), "repeats": int(known.sum()) - len(once),
            "repeats_with_another_prediction": int((kept[number[known]] != prediction[known]).sum()), "never_sent": int((~known).sum()),
            "different_from_batch": int((prediction[known] != np.asarray(expected)[number[known]]).sum())}


def is_correct(a, sent, stored):
    return sent == stored == a["scored_once"] and not (a["lost"] or a["never_sent"] or a["different_from_batch"])


def speed_after(done, left_out):
    """Flows a second from the moment the first `left_out` results were there to the last one. Batches run one after another, so this is the end of a batch."""
    done = np.sort(done)
    seconds = done[-1] - done[left_out - 1]
    return {"flows_counted": len(done) - left_out, "seconds": round(float(seconds), 3), "flows_per_second": round(float((len(done) - left_out) / seconds), 1)}


def delays(sent, done, begin, end):
    counted = (sent >= begin) & (sent < end)
    d = (done - sent)[counted]
    return {"flows_counted": int(counted.sum()), "median": round(float(np.median(d)), 3), "95th_percentile": round(tools.percentile(d, 0.95), 3),
            "largest": round(float(d.max()), 3)}


def batch_times(progress, stages):
    """All batches but the first: how long one takes, how much of it Spark's tasks run, and how much lies outside them and is not shared between threads."""
    rest = [p for p in progress if p["flows"]][1:]
    numbers = {p["batch"] for p in rest}
    whole = sum(p["ms"]["triggerExecution"] for p in rest) / 1000
    tasks = sum(tools.seconds_between(s["from"], s["to"]) for s in stages if s["batch"] in numbers)
    n, flows = len(rest), sum(p["flows"] for p in rest)
    return {"batches": n, "flows_per_batch": round(flows / n, 1), "seconds_per_batch": round(whole / n, 3), "tasks_seconds_per_batch": round(tasks / n, 3),
            "outside_tasks_seconds_per_batch": round((whole - tasks) / n, 3), "outside_tasks_seconds_per_20000_flows": round((whole - tasks) / flows * 20000, 3)}


def without_python(batches):
    """V0 and V2 only: the speed if everything Python does after a batch has been collected took no time. Part of it is T10's bookkeeping, not the demo's work."""
    seconds = batches[-1]["collected"] - batches[0]["collected"] - sum(b["finished"] - b["collected"] for b in batches[:-1])
    return round(sum(b["flows"] for b in batches[1:]) / seconds, 1)


def around_the_gap(done):
    """A crash shows as the longest time without a new result."""
    done = np.sort(done)
    place = int(np.argmax(np.diff(done)))
    return {"results_before_the_kill": place + 1, "seconds_without_results": round(float(done[place + 1] - done[place]), 1)}


# --- the new scorer

def results_topic(broker, name, partitions):
    """Kafka stamps each result when it stores it. The default stamp would be the sender's clock, which says nothing about storing."""
    from confluent_kafka.admin import AdminClient, NewTopic
    admin = AdminClient({"bootstrap.servers": broker})
    if name not in admin.list_topics(timeout=15).topics:
        admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1,
                                      config={"message.timestamp.type": "LogAppendTime"})])[name].result()


def finished_stages(spark):
    """Spark's own record of the tasks, as in stream_score.py."""
    url = f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{spark.sparkContext.applicationId}/stages"
    with urllib.request.urlopen(url, timeout=60) as answer:
        return [{"batch": int(found.group(1)), "tasks": s["numTasks"], "task_ms": s["executorRunTime"], "cpu_ms": s["executorCpuTime"] / 1e6,
                 "from": s["firstTaskLaunchedTime"], "to": s["completionTime"]} for s in json.load(answer)
                if (found := re.search(r"batch = (\d+)", s.get("description", ""))) and s["status"] == "COMPLETE"]


def place(progress):
    """How many flows of the topic are done, whoever scored them: after a restart this process has seen only the rest."""
    return sum((progress["sources"][0]["endOffset"] or {}).get(progress["topic"], {}).values()) if progress else 0


def score(args):
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType
    from stream_score import ensure_topic
    ensure_topic(args.broker, args.topic, args.partitions)
    results_topic(args.broker, args.topic + RESULTS, args.partitions)
    stop = os.path.join(tempfile.mkdtemp(), "stop")
    reader = subprocess.Popen([sys.executable, __file__, "read", "--broker", args.broker, "--topic", args.topic, "--partitions", str(args.partitions),
                               "--folder", args.folder, "--stop-file", stop, "--say-at", str(args.say_at)])
    # The same settings as stream_score.py in the speed test.
    spark = (SparkSession.builder.appName("fast_score").master(f"local[{args.threads}]").config("spark.driver.memory", "2g")
             .config("spark.sql.shuffle.partitions", "2").config("spark.ui.retainedStages", "10000")
             .config("spark.sql.streaming.numRecentProgressUpdates", "10000").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    model = PipelineModel.load(args.model)
    schema = StructType([StructField(c, DoubleType()) for c in model.stages[0].getInputCols()] + [StructField("replay_id", StringType())])
    source = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", args.broker).option("subscribe", args.topic)
              .option("startingOffsets", "earliest" if args.from_start else "latest").option("maxOffsetsPerTrigger", args.max_per_batch))
    flows = (source.load().select(F.from_json(F.col("value").cast("string"), schema).alias("f"), F.unix_millis("timestamp").alias("sent"))
             .select("f.*", "sent"))
    results = model.transform(flows).select(F.to_json(F.struct("replay_id", F.col("prediction").cast("int").alias("prediction"), "sent")).alias("value"))
    query = (results.writeStream.format("kafka").option("kafka.bootstrap.servers", args.broker).option("topic", args.topic + RESULTS)
             .option("checkpointLocation", args.checkpoint or tempfile.mkdtemp()).trigger(processingTime=args.trigger).start())
    while query.isActive and query.lastProgress is None:
        time.sleep(0.5)
    print("READY", flush=True)

    done, moved = 0, time.time()
    while query.isActive and done < args.stop_after:
        time.sleep(0.5)
        now = place({**(query.lastProgress or {"sources": [{"endOffset": None}]}), "topic": args.topic})
        if now != done:
            done, moved = now, time.time()
        if time.time() - moved > args.idle:
            raise SystemExit(f"FAIL no progress for {args.idle}s, {done} flows done")
    if query.exception():
        raise query.exception()
    progress = [{"batch": p["batchId"], "start": p["timestamp"], "flows": p["numInputRows"], "ms": p["durationMs"]} for p in query.recentProgress]
    with open(f"{args.folder}/times.json", "w") as f:
        json.dump({"progress": progress, "stages": finished_stages(spark)}, f)
    query.stop()
    open(stop, "w").close()
    if reader.wait(120):
        raise SystemExit("FAIL the reader of the results stopped with an error")
    spark.stop()
    print(f"DONE {done} flows of the topic are scored", flush=True)


def open_results(args, group):
    from confluent_kafka import Consumer, OFFSET_BEGINNING, TopicPartition
    kafka = Consumer({"bootstrap.servers": args.broker, "group.id": group, "enable.auto.commit": False})
    parts = [TopicPartition(args.topic + RESULTS, p, OFFSET_BEGINNING) for p in range(args.partitions)]
    kafka.assign(parts)
    return kafka, lambda: sum(kafka.get_watermark_offsets(p, timeout=15)[1] for p in parts)


def read(args):
    """Runs beside the scorer and takes its share of the processor, as a page would. Notes only which result came when."""
    kafka, in_topic = open_results(args, args.topic + "-reader")
    parts, offsets, times, said = [], [], [], False
    while True:
        over = os.path.exists(args.stop_file)
        some = kafka.consume(5000, 0.05)
        now = time.time()
        for m in some:
            if m.error():
                raise SystemExit(f"FAIL {m.error()}")
            parts.append(m.partition())
            offsets.append(m.offset())
        times.extend([now] * len(some))
        if args.say_at and not said and len(times) >= args.say_at:
            said = True
            print(f"REACHED {len(times)}", flush=True)
        if over and not some and len(times) >= in_topic():
            break
    np.savez(f"{args.folder}/reader.npz", partition=parts, offset=offsets, received=times)


def read_everything(args):
    """All results once more after the run, apart from the live reader. Its times are joined by partition and offset."""
    kafka, in_topic = open_results(args, args.topic + "-analyse")
    total, rows = in_topic(), []
    while len(rows) < total:
        for m in kafka.consume(5000, 1.0):
            if m.error():
                raise SystemExit(f"FAIL {m.error()}")
            kind, stored = m.timestamp()
            if kind != 2:  # TIMESTAMP_LOG_APPEND_TIME
                raise SystemExit("FAIL the time of a result is not Kafka's own")
            r = json.loads(m.value())
            rows.append((int(r["replay_id"].rsplit("-", 1)[1]), r["prediction"], r["sent"] / 1000, stored / 1000, m.partition(), m.offset()))
    number, prediction, sent, stored, part, offset = (np.array(x) for x in zip(*rows))
    seen = np.load(f"{args.folder}/reader.npz")
    a, b = np.lexsort((offset, part)), np.lexsort((seen["offset"], seen["partition"]))
    if not (np.array_equal(part[a], seen["partition"][b]) and np.array_equal(offset[a], seen["offset"][b])):
        raise SystemExit("FAIL the live reader did not receive every result")
    received = np.empty(len(rows))
    received[a] = seen["received"][b]
    return {"number": number, "prediction": prediction, "sent": sent, "done": stored, "received": received}


def analyse(args):
    from confluent_kafka.admin import AdminClient
    with open(f"{args.folder}/sent.json") as f:
        sent = json.load(f)
    places, batch = np.load(f"{args.folder}/places.npy"), np.load(f"{args.data}/predictions.npy")
    tasks_write, spark = args.way == "tasks", None
    if tasks_write:
        run = read_everything(args)
    elif args.ledger:
        import ledger
        rows, _ = ledger.read(args.ledger)
        run = {"number": np.array([int(r[0].rsplit("-", 1)[1]) for r in rows]), "prediction": np.array([r[3] for r in rows])}
    else:
        times = np.load(f"{args.folder}/times.npz")
        run = {"number": times["number"], "prediction": times["prediction"], "sent": times["sent"], "done": times["scored"]}
    out = {"sent": sent["sent"], "stored": sent["stored"], **account(run["number"], run["prediction"], len(places), batch[places])}
    out["correct"] = is_correct(out, sent["sent"], sent["stored"])
    if not args.ledger:
        with open(f"{args.folder}/times.json") as f:
            spark = json.load(f)
    if args.kind == "crash":
        if tasks_write:
            out.update(around_the_gap(run["done"]))
    elif args.kind == "delay":
        begin, end = sent["start"] + args.warm_up, sent["start"] + args.seconds
        out["delay_seconds"] = delays(run["sent"], run["done"], begin, end)
        out["sent_per_second"] = round(out["delay_seconds"]["flows_counted"] / (end - begin), 1)
        if tasks_write:
            out["delay_until_the_reader_has_it"] = delays(run["sent"], run["received"], begin, end)
        out["batches"] = batch_times(spark["progress"], spark["stages"])
    else:
        sizes = [p["flows"] for p in spark["progress"] if p["flows"]]
        out["batch_sizes"] = sizes
        out.update(speed_after(run["done"], sizes[0]))
        if LATER not in np.cumsum(sizes):
            print(f"No batch ends after {LATER} flows, so no side line")
        else:
            out[f"after_the_first_{LATER}"] = speed_after(run["done"], LATER)["flows_per_second"]
        out["batches"] = batch_times(spark["progress"], spark["stages"])
        if tasks_write:
            out["reader"] = {**speed_after(run["received"], sizes[0]), "seconds_behind_at_the_end": round(float(run["received"].max() - run["done"].max()), 3)}
        else:
            if tools.drained(spark["batches"])["flows_per_second"] != out["flows_per_second"]:
                raise SystemExit("FAIL T10's own calculation gives another speed")
            out["flows_per_second_without_python_after_collecting"] = without_python(spark["batches"])
    with open(f"{args.folder}/result.json", "w") as f:
        json.dump(out, f, indent=1)
    admin = AdminClient({"bootstrap.servers": args.broker})
    delete(admin, [args.topic] + ([args.topic + RESULTS] if tasks_write else []))
    print("analysed, test topics deleted")


def delete(admin, topics):
    for done in admin.delete_topics(topics).values() if topics else []:
        done.result()


def clean(args):
    from confluent_kafka.admin import AdminClient
    admin = AdminClient({"bootstrap.servers": args.broker})
    left = [t for t in admin.list_topics(timeout=15).topics if re.fullmatch(r"fast-[0-9a-f]{8}(-results)?", t)]
    delete(admin, left)
    print(f"{len(left)} test topics of stopped runs deleted")


def figure(args):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from paper_figures import INK
    from speed_figures import BLUE, ORANGE, tidy
    with open(args.report, encoding="utf-8") as f:
        runs = [r for r in json.load(f)["runs"] if r["step"] == "drain"]
    names = {"V0": "V0\ntoday: collected\nin Python, 20,000", "V1": "V1\ntasks write,\n20,000", "V2": "V2\ncollected in\nPython, 50,000", "V3": "V3\ntasks write,\n50,000"}
    fig, ax = plt.subplots(figsize=(7.5, 4.8), layout="constrained")
    for threads, shift, colour, mark in ((1, -0.18, ORANGE, "s"), (4, 0.18, BLUE, "o")):
        for i, v in enumerate(names):
            speed = [r["flows_per_second"] for r in runs if r["variant"] == v and r["threads"] == threads]
            if not speed:
                continue
            middle = statistics.median(speed)
            ax.plot([i + shift] * len(speed), speed, mark, color=colour, markersize=8, alpha=0.6, markeredgecolor="white",
                    label=f"{threads} thread{'s' if threads > 1 else ''}, every run" if v == "V0" else None)
            ax.plot([i + shift - 0.09, i + shift + 0.09], [middle] * 2, color=colour, linewidth=2)
            ax.annotate(f"{middle:,.0f}", (i + shift, max(speed)), (0, 8), textcoords="offset points", ha="center", color=INK, fontsize=9)
    ax.set_xticks(range(len(names)), names.values())
    ax.set_xlim(-0.5, len(names) - 0.5)
    ax.set_ylim(0, 1.22 * max(r["flows_per_second"] for r in runs))
    ax.yaxis.set_major_formatter(lambda v, _: f"{v:,.0f}")
    tidy(ax, "Emptying a full Kafka topic (line and number: middle of the runs)", "Way out of Spark, and flows per batch", "Flows scored per second")
    ax.legend(frameon=False, fontsize=9, loc="upper left", ncols=2)
    fig.savefig(args.figure, dpi=200, facecolor="white")
    print(f"Saved {args.figure}")


def main():
    ap = argparse.ArgumentParser()
    steps = {"score": score, "read": read, "analyse": analyse, "clean": clean, "figure": figure}
    ap.add_argument("step", choices=list(steps))
    ap.add_argument("--broker", default="kafka:9092")
    ap.add_argument("--topic")
    ap.add_argument("--folder")
    ap.add_argument("--partitions", type=int, default=1)
    ap.add_argument("--threads", default="*")
    ap.add_argument("--model", default="data/models/paper/unseen_day/random_forest")
    ap.add_argument("--trigger", default="1 second")
    ap.add_argument("--max-per-batch", type=int, default=20000)
    ap.add_argument("--from-start", action="store_true")
    ap.add_argument("--checkpoint")
    ap.add_argument("--stop-after", type=int, help="stop once this many flows of the topic are scored")
    ap.add_argument("--idle", type=int, default=600)
    ap.add_argument("--say-at", type=int, default=0, help="crash test: print REACHED once the reader has this many results")
    ap.add_argument("--stop-file")
    ap.add_argument("--data", default="data/speed/03-11")
    ap.add_argument("--kind", choices=["drain", "delay", "crash"])
    ap.add_argument("--way", choices=["python", "tasks"])
    ap.add_argument("--ledger")
    ap.add_argument("--warm-up", type=float, default=30)
    ap.add_argument("--seconds", type=float, default=120)
    ap.add_argument("--report", default="docs/results/fast_test.json")
    ap.add_argument("--figure", default="docs/figures/fast_score.png")
    args = ap.parse_args()
    steps[args.step](args)


if __name__ == "__main__":
    main()
