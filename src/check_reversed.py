"""Before T13: are benign flows of 20-02 or 22-02 attack connections recorded in reverse, as on 21-02?

Run: docker compose run --rm spark python src/check_reversed.py

Counts benign flows whose two byte counts both occur, swapped, in an attack flow. Small flows can match
by chance, so the share and the spread over the day matter, not single hits. Stops with an error if
more than --limit of a day's benign flows match. 21-02 is included to show what a real case looks like.
No model is loaded and there is no randomness.
"""
import argparse
import datetime
import json
import os
import sys

from pyspark.sql import SparkSession, functions as F

from check_labels import BWD, FWD, linked, with_swapped_twin

# benign day: {name: (day of the attack flows, attack types)}
COMPARE = {
    "21-02 (known bad)": ("21-02", {"HOIC and LOIC-UDP of 21-02": ("21-02", ["hoic", "loicudp"])}),
    "20-02": ("20-02", {"LOIC-HTTP of 20-02": ("20-02", ["loichttp"]),
                        "HOIC and LOIC-UDP of 21-02": ("21-02", ["hoic", "loicudp"])}),
    "22-02": ("22-02", {"HOIC of 21-02": ("21-02", ["hoic"]), "LOIC-UDP of 21-02": ("21-02", ["loicudp"]),
                        "web attacks of 22-02": ("22-02", ["webbruteforce", "webxss", "websql"])}),
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed_ids2018")
    ap.add_argument("--limit", type=float, default=0.01)
    ap.add_argument("--results", default="docs/results")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("check_reversed").master("local[*]")
             .config("spark.driver.memory", "3g").config("spark.ui.enabled", "false")
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    hour = F.hour(F.to_timestamp("timestamp", "dd/MM/yyyy HH:mm:ss"))
    data = {d: spark.read.parquet(os.path.join(args.data, f"day={d}")).withColumn("hour", hour)
            for d in ("20-02", "21-02", "22-02")}

    report, too_many = {}, []
    for title, (day, attacks) in COMPARE.items():
        benign = data[day].where("is_attack = 0").cache()
        n = benign.count()
        report[title] = {"benign_flows": n, "benign_per_hour": {
            r["hour"]: r["count"] for r in benign.groupBy("hour").count().orderBy("hour").collect()}}
        for name, (attack_day, kinds) in attacks.items():
            attack = data[attack_day].where(F.col("attack").isin(kinds))
            hits = with_swapped_twin(benign, attack).where("twin = 1").cache()
            k = hits.count()
            report[title][name] = {
                "matching": k, "share": round(k / n, 6),
                "matching_per_hour": {r["hour"]: r["count"]
                                      for r in hits.groupBy("hour").count().orderBy("hour").collect()},
                "attack_flows_per_hour": {r["hour"]: r["count"] for r in
                                          attack.groupBy("hour").count().orderBy("hour").collect()},
                "most_common": [r.asDict() for r in hits.groupBy(FWD, BWD, "destination_port").count()
                                .orderBy(F.desc("count"), FWD, BWD, "destination_port").limit(5).collect()]}
            hits.unpersist()
            if k / n > args.limit and "known bad" not in title:
                too_many.append(f"{title} against {name}: {k / n:.2%}")
        benign.unpersist()
    attack = data["20-02"].where("is_attack = 1")
    ends = [[r[0] for r in attack.select(c).distinct().collect()] for c in ("source_ip", "destination_ip")]
    report["20-02"]["benign_linking_victim_and_attacker"] = linked(
        data["20-02"].where("is_attack = 0"), *ends).count()

    out = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(),
           "limit": args.limit, "above_limit": too_many, "days": report}
    print(json.dumps(out, indent=2))
    path = os.path.join(args.results, "ids2018_reversed.json")
    with open(path, "w") as f:
        json.dump(out, f, indent=2)
        f.write("\n")
    print(f"Saved {path}")
    spark.stop()
    if too_many:
        raise SystemExit("Too many benign flows look like reversed attack flows. Do not score.")


if __name__ == "__main__":
    main()
