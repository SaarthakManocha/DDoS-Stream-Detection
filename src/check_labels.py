"""Are the "benign" flows of the other network really benign? Run after new_network.py.

Run: docker compose run --rm spark python src/check_labels.py

A flow recorder can log one connection from both ends. The far end's record has sender and receiver
swapped, and a labelling rule that looks at one direction only then calls it benign.
21-02 has no addresses, so its flows are compared by time, port and byte counts. 20-02 has addresses.
Uses the prepared samples and the saved T12 models. Nothing is trained and there is no randomness.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.sql import SparkSession, functions as F

from cutoffs import MODELS, scored
from train import ratio

FWD, BWD = "total_length_of_fwd_packets", "total_length_of_bwd_packets"
REPLY = 935       # bytes the web server sends back to one HOIC request
FREE_PORT = 1024  # ports from here up are used by clients, not by a web server


def with_swapped_twin(benign, attack):
    """Mark benign flows whose two byte counts both occur, swapped, in an attack flow that has data.
    One of the two may be zero, since some attacks get no answer."""
    twins = (attack.where(f"{FWD} > 0 OR {BWD} > 0")
             .select(F.col(BWD).alias(FWD), F.col(FWD).alias(BWD)).distinct()
             .withColumn("twin", F.lit(1)))
    return benign.join(F.broadcast(twins), [FWD, BWD], "left").fillna(0, ["twin"])


def linked(flows, attackers, victims):
    """Flows between an attacker and a victim, in either direction."""
    a, b = F.col("source_ip"), F.col("destination_ip")
    return flows.where((a.isin(attackers) & b.isin(victims)) | (a.isin(victims) & b.isin(attackers)))


def flagged(rows):
    return {n: {"flows": len(rows), "flagged": int(rows[f"{n}_says"].sum()),
                "share": ratio(int(rows[f"{n}_says"].sum()), len(rows))} for n in MODELS}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed_ids2018")
    ap.add_argument("--models", default="data/models/new_network")
    ap.add_argument("--results", default="docs/results")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("check_labels").master("local[*]")
             .config("spark.driver.memory", "3g").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    day20, day21 = [spark.read.parquet(os.path.join(args.data, f"day={d}")) for d in ("20-02", "21-02")]

    hour = F.hour(F.to_timestamp("timestamp", "dd/MM/yyyy HH:mm:ss"))
    day21 = day21.withColumn("hour", hour).cache()
    hoic, benign = day21.where("attack = 'hoic'"), day21.where("is_attack = 0")
    hours = [r["hour"] for r in hoic.select("hour").distinct().collect()]
    in_hour = benign.where(F.col("hour").isin(hours))
    n, n_hour = benign.count(), in_hour.count()
    both = {"benign_flows": n, "clock_hours_with_hoic": hours, "benign_in_those_hours": n_hour,
            "benign_outside_those_hours": n - n_hour,
            "in_hour_sending_935_bytes_to_a_port_from_1024": in_hour.where(
                (F.col(FWD) == REPLY) & (F.col("destination_port") >= FREE_PORT)).count(),
            "in_hour_with_swapped_byte_counts_of_a_hoic_flow":
                with_swapped_twin(in_hour, hoic).where("twin = 1").count(),
            "outside_hour_with_swapped_byte_counts_of_a_hoic_flow": with_swapped_twin(
                benign.where(~F.col("hour").isin(hours)), hoic).where("twin = 1").count()}

    kind = (F.when((F.col(FWD) == 0) & (F.col(BWD) == 0), "empty").when(F.col(BWD) == REPLY, "935 bytes back")
            .otherwise("other"))
    hoic = hoic.withColumn("kind", kind)
    shapes = {r["kind"]: {"flows": r["n"], "to_port_80": r["p80"], "two_packets_one_way": r["two"]}
              for r in hoic.groupBy("kind").agg(
                  F.count("*").alias("n"), F.sum((F.col("destination_port") == 80).cast("int")).alias("p80"),
                  F.sum(((F.col("total_fwd_packets") == 2) & (F.col("total_backward_packets") == 0))
                        .cast("int")).alias("two")).collect()}
    rows = scored(args.models, hoic, MODELS, ["kind"])
    recall = {k: flagged(g) for k, g in rows.groupby("kind")}

    attack = day20.where("is_attack = 1")
    attackers, victims = [sorted(r[0] for r in attack.select(c).distinct().collect())
                          for c in ("source_ip", "destination_ip")]
    normal = day20.where("is_attack = 0")
    link = linked(normal, attackers, victims).select("flow_id", "timestamp").distinct().withColumn("link", F.lit(1))
    normal = normal.join(F.broadcast(link), ["flow_id", "timestamp"], "left").fillna(0, ["link"])
    rows = scored(args.models, normal, MODELS, ["link"])

    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
              "21-02": {"benign": both, "sampled_hoic_flows": shapes, "hoic_flagged_at_0.5": recall},
              "20-02": {"attacker_addresses": len(attackers), "victim_addresses": len(victims),
                        "benign_flows": len(rows), "benign_linking_victim_and_attacker": int(rows["link"].sum()),
                        "benign_flagged_at_0.5": flagged(rows),
                        "benign_flagged_at_0.5_without_linked": flagged(rows[rows["link"] == 0])}}
    print(json.dumps(report, indent=2))
    path = os.path.join(args.results, "ids2018_labels.json")
    with open(path, "w") as f:
        json.dump(report, f, indent=2)
        f.write("\n")
    print(f"Saved {path}")
    spark.stop()


if __name__ == "__main__":
    main()
