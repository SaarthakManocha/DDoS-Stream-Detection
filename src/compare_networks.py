"""Before any score on the new network: do its columns mean the same as ours?

Run: docker compose run --rm spark python src/compare_networks.py

1. Rules that must hold inside each dataset if units and definitions agree (rate = packets / duration).
   These do not depend on the traffic, so a broken one means a mapping or unit error.
2. Medians of every feature for benign flows. Different networks may differ here for honest reasons.
No model is loaded and there is no randomness.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.sql import SparkSession, functions as F

from train import NOT_FEATURES, PORTS

DAYS = {"01-12": "data/processed", "03-11": "data/processed",
        "20-02": "data/processed_ids2018", "21-02": "data/processed_ids2018",
        "22-02": "data/processed_ids2018"}
PACKETS = "(total_fwd_packets + total_backward_packets)"
BYTES = "(total_length_of_fwd_packets + total_length_of_bwd_packets)"
# name: (left side, right side, which flows)
RULES = {
    "flow_packets_s = packets / seconds": ("flow_packets_s", f"{PACKETS} * 1e6 / flow_duration", "flow_duration > 0"),
    "flow_bytes_s = bytes / seconds": ("flow_bytes_s", f"{BYTES} * 1e6 / flow_duration", "flow_duration > 0"),
    "fwd_packets_s = forward packets / seconds": ("fwd_packets_s", "total_fwd_packets * 1e6 / flow_duration", "flow_duration > 0"),
    "fwd_packet_length_mean = forward bytes / packets": ("fwd_packet_length_mean", "total_length_of_fwd_packets / total_fwd_packets", "total_fwd_packets > 0"),
    "bwd_packet_length_mean = backward bytes / packets": ("bwd_packet_length_mean", "total_length_of_bwd_packets / total_backward_packets", "total_backward_packets > 0"),
    "packet_length_variance = std squared": ("packet_length_variance", "packet_length_std * packet_length_std", "true"),
    "average_packet_size = mean x n+1 / n": ("average_packet_size", f"packet_length_mean * ({PACKETS} + 1) / {PACKETS}", f"{PACKETS} > 0"),
    "avg_fwd_segment_size = fwd_packet_length_mean": ("avg_fwd_segment_size", "fwd_packet_length_mean", "true"),
    "subflow_fwd_packets = total_fwd_packets": ("subflow_fwd_packets", "total_fwd_packets", "true"),
    "subflow_bwd_bytes = total_length_of_bwd_packets": ("subflow_bwd_bytes", "total_length_of_bwd_packets", "true"),
    "min_packet_length <= mean <= max": (None, "min_packet_length <= packet_length_mean + 0.01 AND packet_length_mean <= max_packet_length + 0.01", "true"),
    "flow_iat_max <= flow_duration": (None, "flow_iat_max <= flow_duration * 1.01 + 1", "true"),
}


def holds(left, right):
    """Within 1%: one 2018 file stores some long numbers with three digits only (5.63E+07)."""
    if left is None:
        return F.expr(right)
    return F.expr(f"abs({left} - ({right})) <= 0.01 * greatest(abs({left}), abs({right})) + 1e-6")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default="docs/results")
    args = ap.parse_args()
    spark = (SparkSession.builder.appName("compare_networks").master("local[*]")
             .config("spark.driver.memory", "3g").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    data = {d: spark.read.parquet(os.path.join(p, f"day={d}")) for d, p in DAYS.items()}
    skip = NOT_FEATURES | PORTS | {"fwd_header_length_1"}
    features = [c for c in data["01-12"].columns if c not in skip]
    rules, medians, gaps, protocols = {}, {}, {}, {}
    for day, df in data.items():
        row = df.agg(*[F.avg(F.when(F.expr(where), holds(a, b).cast("double"))).alias(f"r{i}")
                       for i, (a, b, where) in enumerate(RULES.values())]).first()
        rules[day] = {name: round(row[i], 4) for i, name in enumerate(RULES)}
        benign = df.where("is_attack = 0").cache()
        n = benign.count()
        row = benign.agg(*[F.expr(f"percentile_approx({c}, 0.5, 10000)").alias(c) for c in features],
                         *[F.count(c).alias(f"n_{c}") for c in features]).first()
        medians[day] = {c: row[c] for c in features}
        gaps[day] = {c: n - row[f"n_{c}"] for c in features if row[f"n_{c}"] < n}
        protocols[day] = {str(int(r["protocol"])): round(r["count"] / n, 4)
                          for r in benign.groupBy("protocol").count().orderBy("protocol").collect()}
        benign.unpersist()

    print("Share of flows for which each rule holds")
    for name in RULES:
        print(f"  {name:<52}" + "".join(f"{rules[d][name]:>9.4f}" for d in data))
    print("\nBenign median\n" + " " * 34 + "".join(f"{d:>14}" for d in data))
    for c in features:
        print(f"  {c:<32}" + "".join(f"{medians[d][c]:>14,.2f}" for d in data))
    print(f"\nBenign flows per protocol: {protocols}\nBenign gaps: {gaps}")

    path = os.path.join(args.results, "ids2018_columns.json")
    with open(path, "w") as f:
        json.dump({"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
                   "share_of_flows_where_rule_holds": rules, "benign_medians": medians,
                   "benign_share_by_protocol": protocols, "benign_missing_values": gaps}, f, indent=2)
        f.write("\n")
    print(f"Saved {path}")
    spark.stop()


if __name__ == "__main__":
    main()
