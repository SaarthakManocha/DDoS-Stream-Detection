"""T16, step 3: replay every raw 20-02 flow of a few minutes into Kafka, at the times it was recorded.

Run after src/live_alert.py says READY:
  docker compose run --rm spark python src/replay_crowd.py                               (10:12 to 10:16, the demo)
  docker compose run --rm spark python src/replay_crowd.py --start 10:10 --end 10:20    (the test)
This sends rows from a file to the local broker. It creates no network attack traffic.
Recorded times are whole seconds, so the flows of one second are spread evenly over it.
"""
import argparse
import json
import time

import pandas as pd
from confluent_kafka import Producer

from prepare_alert import seconds
from replay import wait_for_go


def due_times(times, start, speed):
    """Seconds after the start of the replay at which each flow is due."""
    place, size = times.groupby(times).cumcount(), times.map(times.value_counts())
    return (times - start + place / size) / speed


def send(args, start, end, due, values, closing):
    """Send every message at its due time and keep replay.json up to date. closing: a last message with a much later time.
    Spark closes a window only when it sees later data. The last message is that later data. Its own window never closes, so it is never counted."""
    if args.go_file:
        wait_for_go(args.go_file)
    failed, late = [], 0.0
    producer = Producer({"bootstrap.servers": args.broker, "linger.ms": 5})
    begin = time.time() + 1
    info = {"start": start, "end": end, "speed": args.speed, "flows": len(values), "wall_start": begin}
    with open(f"{args.folder}/replay.json", "w") as f:
        json.dump(info, f)
    for wait, value in zip(due, values):
        time.sleep(max(0.0, begin + wait - time.time()))
        late = max(late, time.time() - begin - wait)
        producer.produce(args.topic, value, on_delivery=lambda err, _: err and failed.append(err))
        producer.poll(0)
    time.sleep(max(0.0, begin + (end - start) / args.speed - time.time()))
    producer.produce(args.topic, closing)
    unsent = producer.flush(30)
    if failed or unsent:
        raise SystemExit(f"FAIL {len(failed)} rejected, {unsent} unsent; first error: {failed[:1]}")
    with open(f"{args.folder}/replay.json", "w") as f:
        json.dump({**info, "finished": True, "largest_send_delay": round(late, 3)}, f)
    print(f"Sent {len(values):,} flows in {time.time() - begin:.1f}s at {args.speed:g} times real speed; "
          f"at most {late:.3f}s behind schedule")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--broker", default="kafka:9092")
    ap.add_argument("--topic", default="crowd")
    ap.add_argument("--folder", default="data/live_alert")
    ap.add_argument("--start", default="10:12")
    ap.add_argument("--end", default="10:16")
    ap.add_argument("--speed", type=float, default=1, help="1 is real speed")
    ap.add_argument("--go-file", help="load everything, then wait until this file exists")
    args = ap.parse_args()
    start, end = seconds(args.start), seconds(args.end)
    flows = pd.read_parquet(f"{args.folder}/flows.parquet")
    flows = flows[(flows["time"] >= start) & (flows["time"] < end)].reset_index(drop=True)
    if flows.empty:
        raise SystemExit(f"No flows from {args.start} to {args.end}; run src/prepare_alert.py for that stretch")
    due = due_times(flows["time"], start, args.speed)
    values = [json.dumps({"time": int(t), "address": a, "is_attack": int(y)})
              for t, a, y in zip(flows["time"], flows["address"], flows["is_attack"])]
    send(args, start, end, due, values, json.dumps({"time": end + 3600, "address": "end of replay", "is_attack": 0}))


if __name__ == "__main__":
    main()
