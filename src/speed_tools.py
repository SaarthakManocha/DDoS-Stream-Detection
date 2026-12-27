"""T10, the parts that run in the container. src/speed_test.py starts them; only `prepare` is started by hand, once.

Run: docker compose run --rm spark python src/speed_tools.py prepare

  prepare   every 03-11 flow as the message the demo sends, in time order, with the batch answer of the same model
  send      sends the messages at a fixed rate, or as fast as possible with --rate 0
  analyse   one run: delays, waiting flows, the rule for passing, Little's law, or the speed of a drain
"""
import argparse
import datetime
import gzip
import json
import multiprocessing
import os
import random
import time

import numpy as np

LIMIT = 5.0  # seconds: the 95th percentile of the delay must stay below
REACHED = 0.95  # share of the wanted rate that the sender must reach
BEHIND = 1.0  # seconds of traffic by which the waiting flows may grow over the counted time


def growth(times, waiting):
    """Change of the straight line through the counts, from the first to the last of them."""
    slope = np.polyfit(np.asarray(times) - times[0], waiting, 1)[0]
    return float(slope * (times[-1] - times[0]))


def percentile(values, share):
    ordered = np.sort(values)
    return float(ordered[min(int(share * len(ordered)), len(ordered) - 1)])


def verdict(rate, sent_rate, grown, p95):
    """The rule for one run. Every failed part is named."""
    failed = []
    if sent_rate < REACHED * rate:
        failed.append("sender")
    if grown >= BEHIND * rate:
        failed.append("waiting flows grow")
    if p95 >= LIMIT:
        failed.append("delay")
    return failed


def little(rate, mean_delay, mean_waiting):
    """L = arrival rate times time in the system. L counted by Kafka, the right side from the times of single flows."""
    return {"counted": round(mean_waiting, 1), "calculated": round(rate * mean_delay, 1),
            "counted_over_calculated": round(mean_waiting / (rate * mean_delay), 3)}


def which(total, wanted, seed):
    """Places of the flows to send. Fewer than there are: a random sample in time order, as in the demo. More: again from the start."""
    if wanted <= total:
        return np.sort(np.random.default_rng(seed).choice(total, wanted, replace=False))
    return np.arange(wanted) % total


def rates(run, start, warm_up, seconds, rate):
    """run: arrays number, sent, scored, and the counts taken once a second."""
    begin, end = start + warm_up, start + seconds
    counted = (run["sent"] >= begin) & (run["sent"] < end)
    delays = (run["scored"] - run["sent"])[counted]
    length = end - begin
    sent_rate = float(counted.sum() / length)
    samples = [s for s in run["samples"] if begin <= s["time"] < end]
    times, waiting = [s["time"] for s in samples], [s["in_kafka"] - s["scored"] for s in samples]
    span = times[-1] - times[0]
    grown, p95 = growth(times, waiting), percentile(delays, 0.95)
    failed = verdict(rate, sent_rate, grown, p95)
    return {"passed": not failed, "failed_on": failed, "flows_counted": int(counted.sum()), "sent_per_second": round(sent_rate, 1),
            "stored_by_kafka_per_second": round((samples[-1]["in_kafka"] - samples[0]["in_kafka"]) / span, 1),
            "scored_per_second": round(float(((run["scored"] >= begin) & (run["scored"] < end)).sum() / length), 1),
            "delay_seconds": {"median": round(float(np.median(delays)), 3), "mean": round(float(delays.mean()), 3),
                              "95th_percentile": round(p95, 3), "largest": round(float(delays.max()), 3)},
            "waiting": {"counts": len(samples), "mean": round(float(np.mean(waiting)), 1), "largest": max(waiting),
                        "growth": round(grown, 1), "growth_in_seconds_of_traffic": round(grown / rate, 3)},
            "little": little(sent_rate, float(delays.mean()), float(np.mean(waiting)))}


def drained(batches):
    """Speed after the first batch: from its result to the result of the last one."""
    first, rest = batches[0], batches[1:]
    seconds = rest[-1]["collected"] - first["collected"]
    flows = sum(b["flows"] for b in rest)
    return {"batches_counted": len(rest), "flows_counted": flows, "seconds": round(seconds, 3), "flows_per_second": round(flows / seconds, 1),
            "each_batch_per_second": [round(b["flows"] / (b["collected"] - a["collected"])) for a, b in zip(batches, rest)]}


def seconds_between(a, b):
    a, b = (datetime.datetime.strptime(t, "%Y-%m-%dT%H:%M:%S.%f%Z") for t in (a, b))
    return (b - a).total_seconds()


def where_time_goes(batches, progress, stages, begin, end):
    """Of the counted time: how long Spark worked on a batch, and how much of that was scoring and how much plain Python afterwards."""
    inside = [b for b in batches if begin <= b["began"] < end]
    ms = {p["batch"]: p["ms"].get("triggerExecution", 0) for p in progress if p["flows"]}
    numbers = {b["batch"] for b in inside}
    tasks = [s for s in stages if s["batch"] in numbers]
    busy = sum(ms.get(b["batch"], 0) for b in inside) / 1000
    return {"batches": len(inside), "flows_per_batch": round(sum(b["flows"] for b in inside) / len(inside), 1),
            "seconds_per_batch": round(busy / len(inside), 3), "busy_share": round(busy / (end - begin), 3),
            "tasks_seconds_per_batch": round(sum(seconds_between(s["from"], s["to"]) for s in tasks) / len(inside), 3),
            "tasks_added_up_seconds_per_batch": round(sum(s["task_ms"] for s in tasks) / 1000 / len(inside), 3),
            "tasks_processor_seconds_per_batch": round(sum(s["cpu_ms"] for s in tasks) / 1000 / len(inside), 3),
            "scoring_seconds_per_batch": round(sum(b["collected"] - b["began"] for b in inside) / len(inside), 3),
            "python_seconds_per_batch": round(sum(b["finished"] - b["collected"] for b in inside) / len(inside), 3)}


def prepare(args):
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession, functions as F
    spark = (SparkSession.builder.appName("speed_prepare").master("local[*]").config("spark.driver.memory", "3g")
             .config("spark.sql.shuffle.partitions", "16").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    os.makedirs(args.data, exist_ok=True)
    flows = spark.read.parquet(f"data/processed/day={args.day}")
    if args.flows:
        flows = flows.orderBy(F.rand(args.seed)).limit(args.flows)
    ready = flows.withColumn("_message", F.to_json(F.struct(*flows.columns)))
    rows = PipelineModel.load(args.model).transform(ready).orderBy("timestamp").select("_message", "prediction", "is_attack")
    predictions, truths, size = [], [], 0
    with gzip.open(f"{args.data}/messages.jsonl.gz", "wb", compresslevel=1) as f:
        for r in rows.toLocalIterator():
            line = r["_message"].encode()
            f.write(line + b"\n")
            size += len(line)
            predictions.append(int(r["prediction"]))
            truths.append(r["is_attack"])
    spark.stop()
    predictions, truths = np.array(predictions, dtype="int8"), np.array(truths)
    np.save(f"{args.data}/predictions.npy", predictions)
    about = {"day": args.day, "flows": len(truths), "mean_message_bytes": round(size / len(truths), 1),
             "false_alarms": int(((predictions == 1) & (truths == 0)).sum()), "missed_attacks": int(((predictions == 0) & (truths == 1)).sum())}
    with open(f"{args.data}/about.json", "w") as f:
        json.dump(about, f)
    print(json.dumps(about))


def count_waiting(broker, topic, partitions, seed, stop, path):
    """Once in every second, at a random moment of it: Spark's batches start on full seconds, so counts at a fixed moment
    would always see the same point of the rise and fall of the waiting flows."""
    from confluent_kafka import Consumer, TopicPartition
    kafka, pick = Consumer({"bootstrap.servers": broker, "group.id": topic}), random.Random(seed)
    parts = [TopicPartition(topic, p) for p in range(partitions)]
    with open(path, "w") as f:
        second = int(time.time()) + 1
        while not stop.is_set():
            time.sleep(max(0.0, second + pick.random() - time.time()))
            scored = sum(max(p.offset, 0) for p in kafka.committed(parts, timeout=10))
            now = time.time()
            in_kafka = sum(kafka.get_watermark_offsets(p, timeout=10)[1] for p in parts)
            f.write(json.dumps({"time": now, "in_kafka": in_kafka, "scored": scored}) + "\n")
            second = max(second + 1, int(time.time()))


def send(args):
    from confluent_kafka import Consumer, Producer, TopicPartition
    from stream_score import ensure_topic
    stop, counter = multiprocessing.Event(), None
    if args.count:
        counter = multiprocessing.Process(target=count_waiting, args=(args.broker, args.topic, args.partitions, args.seed, stop,
                                                                      f"{args.folder}/waiting.jsonl"))
        counter.start()
    with open(f"{args.data}/about.json") as f:
        total = json.load(f)["flows"]
    places = which(total, args.rows, args.seed)
    needed = np.zeros(total, dtype=bool)
    needed[places] = True
    # Packed, because reading 1.4 GB from the Windows folder took a minute and once more than three.
    with gzip.open(f"{args.data}/messages.jsonl.gz", "rb") as f:
        kept = {i: line[1:-1] for i, line in enumerate(f) if needed[i]}  # without "{" and the line end
    places = places.tolist()
    np.save(f"{args.folder}/places.npy", np.array(places))
    ensure_topic(args.broker, args.topic, args.partitions)
    failed, waits = [], 0

    def confirmed(err, _):
        if err:
            failed.append(str(err))

    producer = Producer({"bootstrap.servers": args.broker, "linger.ms": 5})
    head = f'{{"replay_id":"{args.topic}-'.encode()
    print("START", flush=True)
    start = time.time()
    for i, place in enumerate(places):
        if args.rate:
            early = start + i / args.rate - time.time()
            if early > 0:
                time.sleep(early)
        while True:
            try:
                producer.produce(args.topic, b'%s%d",%s' % (head, i, kept[place]), partition=i % args.partitions, on_delivery=confirmed)
                break
            except BufferError:  # Kafka cannot keep up: wait, and fall behind the wanted rate
                waits += 1
                producer.poll(0.01)
        if i % 100 == 0:
            producer.poll(0)
    unsent = producer.flush(60)
    end = time.time()
    stop.set()
    if counter:
        counter.join()
    if failed or unsent:
        raise SystemExit(f"FAIL {len(failed)} rejected, {unsent} unsent; first error: {failed[:1]}")
    kafka = Consumer({"bootstrap.servers": args.broker, "group.id": "speed-end"})
    stored = sum(kafka.get_watermark_offsets(TopicPartition(args.topic, p), timeout=15)[1] for p in range(args.partitions))
    with open(f"{args.folder}/sent.json", "w") as f:
        json.dump({"start": start, "end": end, "sent": len(places), "stored": stored, "full_queue_waits": waits,
                   "per_second": round(len(places) / (end - start), 1)}, f)
    print(f"SENT {len(places)} in {end - start:.1f}s", flush=True)


def analyse(args):
    from confluent_kafka.admin import AdminClient
    with open(f"{args.folder}/sent.json") as f:
        sent = json.load(f)
    with open(f"{args.folder}/times.json") as f:
        spark = json.load(f)
    times = np.load(f"{args.folder}/times.npz")
    run = {k: times[k] for k in times.files}
    places, batch = np.load(f"{args.folder}/places.npy"), np.load(f"{args.data}/predictions.npy")
    out = {"sent": sent["sent"], "stored": sent["stored"], "scored": len(run["number"]), "scored_once": len(np.unique(run["number"])),
           "different_from_batch": int((batch[places[run["number"]]] != run["prediction"]).sum())}
    if not out["sent"] == out["stored"] == out["scored"] == out["scored_once"]:
        raise SystemExit(f"FAIL the run is not valid: {out}")
    if args.rate:
        with open(f"{args.folder}/waiting.jsonl") as f:
            run["samples"] = [json.loads(line) for line in f]
        out.update(rates(run, sent["start"], args.warm_up, args.seconds, args.rate))
        begin, end = sent["start"] + args.warm_up, sent["start"] + args.seconds
        out["sender_full_queue_waits"] = sent["full_queue_waits"]
        out["seconds_to_finish_afterwards"] = round(float(run["scored"].max()) - sent["end"], 1)
    else:
        out.update(drained(spark["batches"]), filled_per_second=sent["per_second"])
        begin, end = spark["batches"][1]["began"], spark["batches"][-1]["finished"]
    out["spark"] = where_time_goes(spark["batches"], spark["progress"], spark["stages"], begin, end)
    with open(f"{args.folder}/result.json", "w") as f:
        json.dump(out, f, indent=1)
    # This run's own test topic, up to several GB.
    admin = AdminClient({"bootstrap.servers": args.broker})
    for done in admin.delete_topics([args.topic]).values():
        done.result()
    print(f"{datetime.datetime.now():%H:%M:%S} analysed, topic {args.topic} deleted")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=["prepare", "send", "analyse"])
    ap.add_argument("--data", default="data/speed/03-11", help="folder of the prepared messages")
    ap.add_argument("--day", default="03-11")
    ap.add_argument("--flows", type=int, help="prepare: only this many random flows, for a trial")
    ap.add_argument("--model", default="data/models/paper/unseen_day/random_forest")
    ap.add_argument("--broker", default="kafka:9092")
    ap.add_argument("--topic")
    ap.add_argument("--folder")
    ap.add_argument("--rate", type=float, default=0, help="flows per second; 0 is as fast as possible")
    ap.add_argument("--rows", type=int)
    ap.add_argument("--partitions", type=int, default=1)
    ap.add_argument("--count", action="store_true", help="count the waiting flows once a second")
    ap.add_argument("--warm-up", type=float, default=30)
    ap.add_argument("--seconds", type=float, default=120)
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()
    {"prepare": prepare, "send": send, "analyse": analyse}[args.step](args)


if __name__ == "__main__":
    main()
