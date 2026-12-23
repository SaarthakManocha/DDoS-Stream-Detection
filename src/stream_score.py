"""Stage 3b: score flows from Kafka as they arrive. Start this before src/replay.py.

Run: docker compose up -d --wait kafka
     docker compose run --rm spark python src/stream_score.py
Waits up to --wait seconds for the first flow, then stops after --idle seconds without one.
"""
import argparse
import os
import statistics
import tempfile
import time

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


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
    args = ap.parse_args()
    if not os.path.isdir(args.model):
        raise SystemExit(f"No saved model at {args.model}; run src/train.py first")
    ensure_topic(args.broker, args.topic)

    spark = (SparkSession.builder.appName("stream_score").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "2")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    model = PipelineModel.load(args.model)
    features = model.stages[0].getInputCols()  # the imputer lists the columns used in training
    schema = StructType([StructField(c, DoubleType()) for c in features]
                        + [StructField(c, StringType()) for c in ("source_ip", "attack")]
                        + [StructField("is_attack", IntegerType())])
    flows = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", args.broker).option("subscribe", args.topic)
             .option("startingOffsets", "latest").load()
             .select(F.from_json(F.col("value").cast("string"), schema).alias("f"),
                     F.col("timestamp").alias("sent"))
             .select("f.*", "sent"))
    scored = model.transform(flows).select("sent", "source_ip", "attack", "is_attack", "prediction")

    state = {"last": time.time(), "total": 0, "missed": 0, "false_alarms": 0, "waits": []}

    def report(batch, batch_id):
        rows = batch.collect()  # one small batch, not the whole stream
        if not rows:
            return
        # From the producer sending a flow to its prediction being available here.
        now = time.time()
        waits = sorted(now - r["sent"].timestamp() for r in rows)
        flagged = sum(r["prediction"] == 1 for r in rows)
        missed = sum(r["is_attack"] == 1 and r["prediction"] == 0 for r in rows)
        false_alarms = sum(r["is_attack"] == 0 and r["prediction"] == 1 for r in rows)
        state.update(last=now, total=state["total"] + len(rows), missed=state["missed"] + missed,
                     false_alarms=state["false_alarms"] + false_alarms, waits=state["waits"] + waits)
        r = rows[-1]
        print(f"batch {batch_id:>4} | flows {len(rows):>5} | flagged {flagged:>5} | wrong {missed + false_alarms:>4}"
              f" | latency median {statistics.median(waits):.2f}s max {waits[-1]:.2f}s"
              f" | last: {r['source_ip']} -> {'ATTACK' if r['prediction'] == 1 else 'benign'}"
              f" (truth: {r['attack']})", flush=True)

    query = (scored.writeStream.foreachBatch(report)
             .option("checkpointLocation", tempfile.mkdtemp())
             .trigger(processingTime=args.trigger).start())
    # "latest" is fixed when the first trigger runs; flows sent before that would be missed.
    while query.isActive and query.lastProgress is None:
        time.sleep(0.5)
    print("READY: start src/replay.py now", flush=True)

    state["last"] = time.time()
    while query.isActive and time.time() - state["last"] < (
            args.idle if state["total"] else args.wait):
        time.sleep(1)
    if query.exception():
        raise query.exception()
    query.stop()
    spark.stop()
    if not state["total"]:
        raise SystemExit(f"FAIL no flows arrived within {args.wait}s")
    print(f"DONE scored {state['total']:,} flows, {state['missed'] + state['false_alarms']:,} wrong"
          f" ({state['missed']:,} missed attacks, {state['false_alarms']:,} false alarms)"
          f" | latency median {statistics.median(state['waits']):.2f}s max {max(state['waits']):.2f}s")


if __name__ == "__main__":
    main()
