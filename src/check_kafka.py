"""Can Spark write to Kafka and stream the same messages back?

Run: docker compose up -d --wait kafka
     docker compose run --rm spark python src/check_kafka.py
Made-up messages: this tests the connection only.
"""
import tempfile
import uuid

from pyspark.sql import SparkSession

BROKER = "kafka:9092"


def main():
    topic = f"check-{uuid.uuid4().hex[:8]}"
    spark = (SparkSession.builder.appName("check_kafka").master("local[2]")
             .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    sent = {(str(i), f"message {i}") for i in range(20)}
    (spark.createDataFrame(sorted(sent), ["key", "value"]).write.format("kafka")
     .option("kafka.bootstrap.servers", BROKER).option("topic", topic).save())

    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", BROKER).option("subscribe", topic)
              .option("startingOffsets", "earliest").load()
              .selectExpr("CAST(key AS STRING) AS key", "CAST(value AS STRING) AS value"))
    query = (stream.writeStream.format("memory").queryName("received")
             .option("checkpointLocation", tempfile.mkdtemp())
             .trigger(availableNow=True).start())
    finished = query.awaitTermination(60)
    rows = [(r["key"], r["value"]) for r in spark.table("received").collect()]
    spark.stop()

    if not finished or len(rows) != len(sent) or set(rows) != sent:
        raise SystemExit(f"FAIL sent {len(sent)}, received {len(rows)}, finished={finished}")
    print(f"PASS {len(rows)} messages sent and streamed back through {BROKER}")


if __name__ == "__main__":
    main()
