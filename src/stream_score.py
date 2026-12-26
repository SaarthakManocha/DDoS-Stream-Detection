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
"""
import argparse
import json
import os
import statistics
import tempfile
import time

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

import dashboard
import ledger


def ensure_topic(broker, topic):
    """Spark cannot subscribe to a topic that does not exist yet."""
    admin = AdminClient({"bootstrap.servers": broker})
    if topic not in admin.list_topics(timeout=15).topics:
        try:
            admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])[topic].result()
        except KafkaException as e:
            if e.args[0].name() != "TOPIC_ALREADY_EXISTS":
                raise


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
    args = ap.parse_args()
    if not os.path.isdir(args.model):
        raise SystemExit(f"No saved model at {args.model}; run src/train.py first")
    ensure_topic(args.broker, args.topic)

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

    spark = (SparkSession.builder.appName("stream_score").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "2")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    model = PipelineModel.load(args.model)
    features = model.stages[0].getInputCols()  # the imputer lists the columns used in training
    schema = StructType([StructField(c, DoubleType()) for c in features]
                        + [StructField(c, StringType()) for c in ("source_ip", "attack", "replay_id")]
                        + [StructField("is_attack", IntegerType())])
    flows = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", args.broker).option("subscribe", args.topic)
             .option("startingOffsets", "latest").load()
             .select(F.from_json(F.col("value").cast("string"), schema).alias("f"),
                     F.col("timestamp").alias("sent"), "offset")
             .select("f.*", "sent", "offset"))
    keep = ["sent", "offset", "source_ip", "attack", "is_attack", "prediction", "replay_id"]
    if engine:
        type_model, types, _ = train_types.load(args.response)
        scored = train_types.add_scores(flows, model, type_model)
        scored = (scored.withColumn("prediction", (F.col("attack_probability") >= respond.FLAGGED).cast("double"))
                  .select(*keep, "attack_probability", "type_index", "type_probability"))
    else:
        scored = model.transform(flows).select(*keep)

    state = {"last": time.time()}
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
        rows = batch.collect()  # one small batch, not the whole stream
        if not rows:
            return
        # From the producer sending a flow to its prediction being available here.
        now = time.time()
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

    query = (scored.writeStream.foreachBatch(report)
             .option("checkpointLocation", args.checkpoint or tempfile.mkdtemp())
             .trigger(processingTime=args.trigger).start())
    # "latest" is fixed when the first trigger runs; flows sent before that would be missed.
    while query.isActive and query.lastProgress is None:
        time.sleep(0.5)
    totals.ready = True
    print("READY: start src/replay.py now", flush=True)

    state["last"] = time.time()
    while query.isActive and time.time() - state["last"] < (
            args.idle if totals.scored else args.wait):
        time.sleep(1)
    if query.exception():
        raise query.exception()
    query.stop()
    spark.stop()
    if not totals.scored:
        raise SystemExit(f"FAIL no flows arrived within {args.wait}s")
    print(f"DONE scored {totals.scored:,} flows, {totals.missed + totals.false_alarms:,} wrong"
          f" ({totals.missed:,} missed attacks, {totals.false_alarms:,} false alarms)"
          f" | latency median {statistics.median(totals.waits):.2f}s max {max(totals.waits):.2f}s")


if __name__ == "__main__":
    main()
