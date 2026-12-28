"""Stage 3b: score flows from Kafka as they arrive. Start this before src/replay.py.

Run: docker compose up -d --wait kafka
     docker compose run --rm -p 127.0.0.1:8050:8050 spark python src/stream_score.py
Live page: http://localhost:8050 (needs the -p part; the terminal output works without it).
Waits up to --wait seconds for the first flow, then stops after --idle seconds without one.

To survive a crash, give it --checkpoint (a fixed folder where Spark keeps its place in the topic) and
--ledger (a file with every scored flow). Started again with the same two, it continues where it stopped.
Spark may then repeat the last batch: the ledger keeps both copies, the totals count a flow once.
Use a new checkpoint folder for a new Kafka topic. Without --checkpoint a restart sees only new flows.

With --response data/models/response each flow also gets a class, a risk level and a simulated response (src/respond.py), shown on
the page and written to --response-log. That state is in memory: it does not survive a restart, also not with --checkpoint.

With --warm-up FOLDER the scorer first sends itself a few batches of flows from that folder and waits for them, because Spark's first batches
are slow. They are counted nowhere: not in the totals, not in the ledger and not in the rules. demo.py uses this and --stop-file (T19).

The options under "speed test" are for src/speed_test.py (T10). Without them nothing changes for the demo.
"""
import argparse
import json
import os
import statistics
import tempfile
import time

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

import dashboard
import ledger


def ensure_topic(broker, topic, partitions=1):
    """Spark cannot subscribe to a topic that does not exist yet."""
    admin = AdminClient({"bootstrap.servers": broker})
    if topic not in admin.list_topics(timeout=15).topics:
        try:
            admin.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])[topic].result()
        except KafkaException as e:
            if e.args[0].name() != "TOPIC_ALREADY_EXISTS":
                raise


WARM = "warmup-"  # marks the flows that only warm Spark up
WARM_ROUNDS, WARM_FLOWS = 10, 200  # 200 flows are one second of the demo's traffic


def warm_up(spark, args, state):
    """Send a batch, wait until it is scored, send the next. The flows have another ID than the replayed ones."""
    values = [r["value"] for r in spark.read.parquet(args.warm_up).limit(WARM_ROUNDS * WARM_FLOWS)
              .select(F.to_json(F.struct("*")).alias("value")).collect()]
    producer = Producer({"bootstrap.servers": args.broker})
    for start in range(0, len(values), WARM_FLOWS):
        some = values[start:start + WARM_FLOWS]
        for i, value in enumerate(some, start):
            producer.produce(args.topic, json.dumps({**json.loads(value), "replay_id": f"{WARM}{i}"}))
        if producer.flush(30):
            raise SystemExit("FAIL Kafka did not take the warm-up flows")
        end = time.time() + 60
        while state["warm"] < start + len(some):
            if time.time() > end:
                raise SystemExit("FAIL the warm-up flows were not scored within 60s")
            time.sleep(0.05)


class Speed:
    """What the speed test needs from the scorer: its place in the topic, told to Kafka after every batch, and the times of every flow.

    Spark keeps its place to itself, so without this Kafka could not say how many flows are waiting.
    The times stay in memory and are written once, at the end: no file is touched while flows are being scored.
    """

    def __init__(self, broker, topic, group, partitions):
        self.topic, self.flows, self.batches = topic, [], []
        self.kafka = Consumer({"bootstrap.servers": broker, "group.id": group, "enable.auto.commit": False})
        self.place = {p: 0 for p in range(partitions)}
        self.commit({})

    def commit(self, highest):
        self.place.update({p: offset + 1 for p, offset in highest.items()})
        self.kafka.commit(offsets=[TopicPartition(self.topic, p, o) for p, o in self.place.items()], asynchronous=False)

    def add(self, rows, now):
        highest = {}
        for r in rows:
            highest[r["partition"]] = max(r["offset"], highest.get(r["partition"], -1))
        self.commit(highest)
        self.flows.append(([int(r["replay_id"].rsplit("-", 1)[1]) for r in rows], [r["sent"].timestamp() for r in rows],
                           now, [r["prediction"] for r in rows]))

    def save(self, path, progress, spark):
        import re
        import urllib.request

        import numpy as np
        # Spark's own record of the tasks: how long they ran is not the same as how long a batch took.
        url = f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{spark.sparkContext.applicationId}/stages"
        with urllib.request.urlopen(url, timeout=60) as answer:
            stages = [{"batch": int(found.group(1)), "tasks": s["numTasks"], "task_ms": s["executorRunTime"], "cpu_ms": s["executorCpuTime"] / 1e6,
                       "from": s["firstTaskLaunchedTime"], "to": s["completionTime"]} for s in json.load(answer)
                      if (found := re.search(r"batch = (\d+)", s.get("description", ""))) and s["status"] == "COMPLETE"]
        np.savez(path, number=np.concatenate([np.array(f[0], dtype="int64") for f in self.flows]),
                 sent=np.concatenate([np.array(f[1]) for f in self.flows]),
                 scored=np.concatenate([np.full(len(f[0]), f[2]) for f in self.flows]),
                 prediction=np.concatenate([np.array(f[3], dtype="int8") for f in self.flows]))
        with open(path.replace(".npz", ".json"), "w") as f:
            json.dump({"batches": self.batches, "progress": progress, "stages": stages}, f)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--broker", default="kafka:9092")
    ap.add_argument("--topic", default="flows")
    ap.add_argument("--model", default="data/models/01-12_to_03-11/logistic_regression")
    ap.add_argument("--trigger", default="1 second")
    ap.add_argument("--wait", type=int, default=600)
    ap.add_argument("--idle", type=int, default=60)
    ap.add_argument("--driver-memory", default="2g")
    ap.add_argument("--port", type=int, default=8050, help="port of the live page; 0 turns it off")
    ap.add_argument("--checkpoint", help="fixed folder, so that a restart continues where the last run stopped")
    ap.add_argument("--ledger", help="append every scored flow to this file")
    ap.add_argument("--response", help="folder with the attack-type model; turns on risk levels and the simulated response")
    ap.add_argument("--response-log", help="append every flow's class, risk and response to this file")
    ap.add_argument("--hold", type=float, default=0,
                    help="crash test only: seconds to wait between saving a batch and letting Spark mark it done")
    ap.add_argument("--warm-up", help="folder with flows to warm Spark up with before READY; they are not counted")
    ap.add_argument("--stop-file", help="also stop as soon as this file exists")
    speed_options = ap.add_argument_group("speed test")
    speed_options.add_argument("--times", help="write send time, score time and prediction of every flow to this .npz file at the end")
    speed_options.add_argument("--threads", default="*", help="tasks Spark may run at the same time")
    speed_options.add_argument("--partitions", type=int, default=1, help="of the topic, if it does not exist yet")
    speed_options.add_argument("--from-start", action="store_true", help="also score flows that were sent before the start")
    speed_options.add_argument("--max-per-batch", type=int, help="most flows Spark takes at once")
    speed_options.add_argument("--stop-after", type=int, help="stop once this many flows are scored")
    args = ap.parse_args()
    if not os.path.isdir(args.model):
        raise SystemExit(f"No saved model at {args.model}; run src/train.py first")
    ensure_topic(args.broker, args.topic, args.partitions)

    engine = None
    if args.response:
        import respond
        import train_types
        with open(os.path.join(args.response, "types.json")) as f:
            engine = respond.Response(json.load(f)["cutoff"])
    totals = dashboard.Totals(args.model, response=bool(engine))
    if args.port:
        try:
            dashboard.serve(totals, args.port)
        except OSError as e:
            print(f"No live page, scoring goes on without it: {e}", flush=True)

    spark = (SparkSession.builder.appName("stream_score").master(f"local[{args.threads}]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.retainedStages", "10000" if args.times else "1000")
             .config("spark.sql.streaming.numRecentProgressUpdates", "10000" if args.times else "100")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    model = PipelineModel.load(args.model)
    features = model.stages[0].getInputCols()  # the imputer lists the columns used in training
    schema = StructType([StructField(c, DoubleType()) for c in features]
                        + [StructField(c, StringType()) for c in ("source_ip", "attack", "replay_id")]
                        + [StructField("is_attack", IntegerType())])
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", args.broker).option("subscribe", args.topic)
              .option("startingOffsets", "earliest" if args.from_start else "latest"))
    if args.max_per_batch:
        source = source.option("maxOffsetsPerTrigger", args.max_per_batch)
    flows = (source.load()
             .select(F.from_json(F.col("value").cast("string"), schema).alias("f"),
                     F.col("timestamp").alias("sent"), "offset", "partition")
             .select("f.*", "sent", "offset", "partition"))
    keep = ["sent", "offset", "source_ip", "attack", "is_attack", "prediction", "replay_id"] + (["partition"] if args.times else [])
    if engine:
        type_model, types, _ = train_types.load(args.response)
        scored = train_types.add_scores(flows, model, type_model)
        scored = (scored.withColumn("prediction", (F.col("attack_probability") >= respond.FLAGGED).cast("double"))
                  .select(*keep, "attack_probability", "type_index", "type_probability"))
    else:
        scored = model.transform(flows).select(*keep)

    state = {"last": time.time(), "warm": 0}
    speed = Speed(args.broker, args.topic, args.topic, args.partitions) if args.times else None
    seen = ledger.open_for_append(args.ledger) if args.ledger else set()

    def respond_to(rows, now):
        """The rules need the flows in the order in which they were sent, on the clock of their sending."""
        decided = []
        for r in sorted(rows, key=lambda r: r["offset"]):
            sent = r["sent"].timestamp()
            decided.append({"flow": r["replay_id"], "offset": r["offset"], "source": r["source_ip"], "is_attack": r["is_attack"],
                            "attack": r["attack"], "sent": sent, "scored": now, "attack_probability": r["attack_probability"],
                            "type": types[r["type_index"]], "type_probability": r["type_probability"],
                            **engine.decide(r["replay_id"], r["source_ip"], sent, r["attack_probability"], r["type_probability"])})
        totals.add_response(decided)
        if args.response_log:
            with open(args.response_log, "a", encoding="utf-8") as f:
                f.write("".join(json.dumps(d) + "\n" for d in decided))

    def report(batch, batch_id):
        began = time.time()
        rows = batch.collect()  # one small batch, not the whole stream
        if not rows:
            return
        if args.warm_up and (warm := sum(r["replay_id"].startswith(WARM) for r in rows)):
            rows = [r for r in rows if not r["replay_id"].startswith(WARM)]
            state["warm"] += warm
            if not rows:
                return
        # From the producer sending a flow to its prediction being available here.
        now = time.time()
        if speed:
            speed.add(rows, now)
        if args.ledger:
            ledger.append(args.ledger, [(r["replay_id"], batch_id, r["is_attack"], r["prediction"],
                                         round(now - r["sent"].timestamp(), 3)) for r in rows])
            time.sleep(args.hold)
            repeats = [r for r in rows if r["replay_id"] in seen]
            rows = [r for r in rows if r["replay_id"] not in seen]
            seen.update(r["replay_id"] for r in rows)
            if repeats:
                print(f"batch {batch_id:>4} | {len(repeats)} flows were scored before the restart, not counted again",
                      flush=True)
            if not rows:
                state["last"] = now
                return
        waits = sorted(now - r["sent"].timestamp() for r in rows)
        flagged, missed, false_alarms = totals.add(
            [(r["source_ip"], r["is_attack"], r["prediction"]) for r in rows], waits, now)
        if engine:
            respond_to(rows, now)
        state["last"] = now
        r = rows[-1]
        print(f"batch {batch_id:>4} | flows {len(rows):>5} | flagged {flagged:>5} | wrong {missed + false_alarms:>4}"
              f" | latency median {statistics.median(waits):.2f}s max {waits[-1]:.2f}s"
              f" | last: {r['source_ip']} -> {'ATTACK' if r['prediction'] == 1 else 'benign'}"
              f" (truth: {r['attack']})", flush=True)
        if speed:
            speed.batches.append({"batch": batch_id, "flows": len(rows), "began": began, "collected": now, "finished": time.time()})

    query = (scored.writeStream.foreachBatch(report)
             .option("checkpointLocation", args.checkpoint or tempfile.mkdtemp())
             .trigger(processingTime=args.trigger).start())
    # "latest" is fixed when the first trigger runs; flows sent before that would be missed.
    while query.isActive and query.lastProgress is None:
        time.sleep(0.5)
    if args.warm_up:
        warm_up(spark, args, state)
        totals.warm_up = state["warm"]
        print(f"Warmed up with {state['warm']:,} flows, which are not counted", flush=True)
    totals.ready = True
    print("READY: start src/replay.py now", flush=True)

    state["last"] = time.time()
    while query.isActive and time.time() - state["last"] < (
            args.idle if totals.scored else args.wait) and not (args.stop_after and totals.scored >= args.stop_after) \
            and not (args.stop_file and os.path.exists(args.stop_file)):
        time.sleep(1)
    if query.exception():
        raise query.exception()
    if speed and totals.scored:
        time.sleep(2)  # the last batch's own times arrive after it
        speed.save(args.times, [{"batch": p["batchId"], "start": p["timestamp"], "flows": p["numInputRows"], "ms": p["durationMs"]}
                                for p in query.recentProgress], spark)
    query.stop()
    spark.stop()
    if not totals.scored:
        raise SystemExit(f"FAIL no flows arrived within {args.wait}s")
    print(f"DONE scored {totals.scored:,} flows, {totals.missed + totals.false_alarms:,} wrong"
          f" ({totals.missed:,} missed attacks, {totals.false_alarms:,} false alarms)"
          f" | latency median {statistics.median(totals.waits):.2f}s max {max(totals.waits):.2f}s")


if __name__ == "__main__":
    main()
