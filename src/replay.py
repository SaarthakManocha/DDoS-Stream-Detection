"""Stage 3a: replay recorded, held-out flows into Kafka at a fixed rate, in their original order.

Run: docker compose run --rm spark python src/replay.py --rate 200 --rows 5000
This sends rows from a file to the local broker. It creates no network attack traffic.
"""
import argparse
import json
import os
import time
import uuid

from confluent_kafka import Producer
from pyspark.sql import SparkSession, functions as F


def with_id(message, new_id):
    """A replay_id already in the message wins over the new one."""
    return json.dumps({"replay_id": new_id, **json.loads(message)})


def wait_for_go(path):
    """Everything is loaded; start when the file appears. So the first flow follows the presenter's key press at once."""
    print("LOADED: waiting for the start signal", flush=True)
    while not os.path.exists(path):
        time.sleep(0.05)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--broker", default="kafka:9092")
    ap.add_argument("--topic", default="flows")
    ap.add_argument("--data", default="data/models/01-12_to_03-11/test",
                    help="test rows saved by train.py; the default is a day the model never saw")
    ap.add_argument("--rate", type=float, default=200, help="flows per second")
    ap.add_argument("--rows", type=int, default=5000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--sent-log", help="write the ID of every flow Kafka has confirmed to this file")
    ap.add_argument("--go-file", help="load everything, then wait until this file exists")
    args = ap.parse_args()
    if not os.path.isdir(args.data):
        raise SystemExit(f"No test rows at {args.data}; run src/train.py first")

    spark = (SparkSession.builder.appName("replay").master("local[2]")
             .config("spark.driver.memory", "1g").config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    # Pick rows from the whole period, then restore time order.
    messages = [r["value"] for r in
                (spark.read.parquet(args.data).orderBy(F.rand(args.seed)).limit(args.rows)
                 .orderBy("timestamp").select(F.to_json(F.struct("*")).alias("value")).collect())]
    spark.stop()
    # The data's own flow_id repeats, so every sent flow gets an ID of its own: this replay, then its place in it.
    # Rows that already have a replay_id keep it (T20 compares each flow with its batch prediction).
    replay = uuid.uuid4().hex[:8]
    messages = [with_id(m, f"{replay}-{i}") for i, m in enumerate(messages)]
    log = open(args.sent_log, "w") if args.sent_log else None

    def confirmed(err, message):
        if err:
            failed.append(err)
        elif log:
            print(json.loads(message.value())["replay_id"], file=log, flush=True)

    if args.go_file:
        wait_for_go(args.go_file)
    failed = []
    producer = Producer({"bootstrap.servers": args.broker, "linger.ms": 5})
    start = time.time()
    for i, value in enumerate(messages):
        time.sleep(max(0.0, start + i / args.rate - time.time()))
        producer.produce(args.topic, value, on_delivery=confirmed)
        producer.poll(0)
    unsent = producer.flush(30)
    if failed or unsent:
        raise SystemExit(f"FAIL {len(failed)} rejected, {unsent} unsent; first error: {failed[:1]}")
    seconds = time.time() - start
    print(f"Sent {len(messages):,} flows in {seconds:.1f}s ({len(messages) / seconds:.0f} per second)")


if __name__ == "__main__":
    main()
