"""Stage 3a: replay recorded, held-out flows into Kafka at a fixed rate, in their original order.

Run: docker compose run --rm spark python src/replay.py --rate 200 --rows 5000
This sends rows from a file to the local broker. It creates no network attack traffic.
"""
import argparse
import os
import time

from confluent_kafka import Producer
from pyspark.sql import SparkSession, functions as F


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--broker", default="kafka:9092")
    ap.add_argument("--topic", default="flows")
    ap.add_argument("--data", default="data/models/01-12_to_03-11/test",
                    help="test rows saved by train.py; the default is a day the model never saw")
    ap.add_argument("--rate", type=float, default=200, help="flows per second")
    ap.add_argument("--rows", type=int, default=5000)
    ap.add_argument("--seed", type=int, default=42)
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

    failed = []
    producer = Producer({"bootstrap.servers": args.broker, "linger.ms": 5})
    start = time.time()
    for i, value in enumerate(messages):
        time.sleep(max(0.0, start + i / args.rate - time.time()))
        producer.produce(args.topic, value, on_delivery=lambda err, _: err and failed.append(err))
        producer.poll(0)
    unsent = producer.flush(30)
    if failed or unsent:
        raise SystemExit(f"FAIL {len(failed)} rejected, {unsent} unsent; first error: {failed[:1]}")
    seconds = time.time() - start
    print(f"Sent {len(messages):,} flows in {seconds:.1f}s ({len(messages) / seconds:.0f} per second)")


if __name__ == "__main__":
    main()
