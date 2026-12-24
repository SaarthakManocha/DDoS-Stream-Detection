"""Bring CSE-CIC-IDS2018, a different network, into the same columns as our prepared CICDDoS2019 data.

Run: docker compose run --rm spark python src/prepare_ids2018.py [--days 20-02]

Keeps at most --per-attack flows of each attack type and --benign benign flows per day. Stops on any
column, label, number or timestamp it does not understand instead of guessing.
"""
import argparse
import datetime
import os

from pyspark.sql import SparkSession, Window, functions as F

from prepare_data import COUNT_COLS, attack_counts, clean_name, find_csvs, number, save_counts

DAYS = ("20-02", "21-02", "22-02")
# 22-02 has a few flows dated January 1970. They are dropped; more than this many stops the run.
WRONG_DATES_ALLOWED = {"22-02": 100}
TEXT = {"flow_id", "source_ip", "destination_ip", "timestamp", "label"}
LABELS = {"Benign": "benign", "DDoS attacks-LOIC-HTTP": "loichttp",
          "DDOS attack-HOIC": "hoic", "DDOS attack-LOIC-UDP": "loicudp",
          # Web attacks on 22-02: kept for the label check only, never used for training or testing.
          "Brute Force -Web": "webbruteforce", "Brute Force -XSS": "webxss", "SQL Injection": "websql"}
# Their shortened name -> our name. fwd_header_length_1, a copy of fwd_header_length, is not in this data.
NAMES = {
    "src_ip": "source_ip", "src_port": "source_port", "dst_ip": "destination_ip",
    "dst_port": "destination_port",
    "tot_fwd_pkts": "total_fwd_packets", "tot_bwd_pkts": "total_backward_packets",
    "totlen_fwd_pkts": "total_length_of_fwd_packets", "totlen_bwd_pkts": "total_length_of_bwd_packets",
    "fwd_pkt_len_max": "fwd_packet_length_max", "fwd_pkt_len_min": "fwd_packet_length_min",
    "fwd_pkt_len_mean": "fwd_packet_length_mean", "fwd_pkt_len_std": "fwd_packet_length_std",
    "bwd_pkt_len_max": "bwd_packet_length_max", "bwd_pkt_len_min": "bwd_packet_length_min",
    "bwd_pkt_len_mean": "bwd_packet_length_mean", "bwd_pkt_len_std": "bwd_packet_length_std",
    "flow_byts_s": "flow_bytes_s", "flow_pkts_s": "flow_packets_s",
    "fwd_iat_tot": "fwd_iat_total", "bwd_iat_tot": "bwd_iat_total",
    "fwd_header_len": "fwd_header_length", "bwd_header_len": "bwd_header_length",
    "fwd_pkts_s": "fwd_packets_s", "bwd_pkts_s": "bwd_packets_s",
    "pkt_len_min": "min_packet_length", "pkt_len_max": "max_packet_length",
    "pkt_len_mean": "packet_length_mean", "pkt_len_std": "packet_length_std",
    "pkt_len_var": "packet_length_variance",
    "fin_flag_cnt": "fin_flag_count", "syn_flag_cnt": "syn_flag_count", "rst_flag_cnt": "rst_flag_count",
    "psh_flag_cnt": "psh_flag_count", "ack_flag_cnt": "ack_flag_count", "urg_flag_cnt": "urg_flag_count",
    "ece_flag_cnt": "ece_flag_count", "pkt_size_avg": "average_packet_size",
    "fwd_seg_size_avg": "avg_fwd_segment_size", "bwd_seg_size_avg": "avg_bwd_segment_size",
    "fwd_byts_b_avg": "fwd_avg_bytes_bulk", "fwd_pkts_b_avg": "fwd_avg_packets_bulk",
    "fwd_blk_rate_avg": "fwd_avg_bulk_rate", "bwd_byts_b_avg": "bwd_avg_bytes_bulk",
    "bwd_pkts_b_avg": "bwd_avg_packets_bulk", "bwd_blk_rate_avg": "bwd_avg_bulk_rate",
    "subflow_fwd_pkts": "subflow_fwd_packets", "subflow_fwd_byts": "subflow_fwd_bytes",
    "subflow_bwd_pkts": "subflow_bwd_packets", "subflow_bwd_byts": "subflow_bwd_bytes",
    "init_fwd_win_byts": "init_win_bytes_forward", "init_bwd_win_byts": "init_win_bytes_backward",
    "fwd_act_data_pkts": "act_data_pkt_fwd", "fwd_seg_size_min": "min_seg_size_forward",
}
# Spelled the same in both datasets.
SAME = {"flow_id", "protocol", "timestamp", "flow_duration", "label", "cwe_flag_count", "down_up_ratio",
        *(f"flow_iat_{x}" for x in ("mean", "std", "max", "min")),
        *(f"{d}_iat_{x}" for d in ("fwd", "bwd") for x in ("mean", "std", "max", "min")),
        *(f"{d}_{x}_flags" for d in ("fwd", "bwd") for x in ("psh", "urg")),
        *(f"{s}_{x}" for s in ("active", "idle") for x in ("mean", "std", "max", "min"))}
# Every feature the 2019 models use must be there. Addresses, flow ID and source port may be absent.
OPTIONAL = {"flow_id", "source_ip", "source_port", "destination_ip"}


def our_names(header):
    names = [clean_name(c) for c in header]
    unknown = [n for n in names if n not in NAMES and n not in SAME]
    missing = (set(NAMES.values()) | SAME) - OPTIONAL - {NAMES.get(n, n) for n in names}
    if unknown or missing or len(set(names)) != len(names):
        raise SystemExit(f"Columns do not match. Unknown: {unknown}. Missing: {sorted(missing)}. "
                         f"Repeated: {sorted({n for n in names if names.count(n) > 1})}")
    return [NAMES.get(n, n) for n in names]


def on_day(day):
    """False also for a timestamp that cannot be read."""
    when = F.to_timestamp("timestamp", "dd/MM/yyyy HH:mm:ss")
    return F.coalesce(F.date_format(when, "dd-MM-yyyy") == f"{day}-2018", F.lit(False))


def drop_wrong_dates(df, day):
    allowed = WRONG_DATES_ALLOWED.get(day, 0)
    if not allowed:
        return df  # check_values stops at the first wrong date
    wrong = df.where(~on_day(day)).count()
    print(f"{day}  dropped {wrong} flows with another date (at most {allowed} allowed)")
    if wrong > allowed:
        raise SystemExit(f"{day}: too many flows with another date")
    return df.where(on_day(day))


def check_values(df, day):
    """Count values that would silently turn into gaps, and stop if there are any."""
    numbers = [c for c in df.columns if c not in TEXT]
    bad = [F.sum((F.col(c).isNotNull() & F.col(c).cast("double").isNull()).cast("int")).alias(c)
           for c in numbers]
    row = df.agg(*bad, F.sum((~on_day(day)).cast("int")).alias("timestamp")).first().asDict()
    bad = {c: n for c, n in row.items() if n}
    if bad:
        raise SystemExit(f"{day}: values that cannot be read, per column: {bad}")


def prepare(df):
    attack = F.create_map(*[F.lit(x) for pair in LABELS.items() for x in pair])[F.trim("label")]
    return (df.select(*[F.col(c) if c in TEXT else number(c) for c in df.columns], attack.alias("attack"))
              .withColumn("is_attack", (F.col("attack") != "benign").cast("int")))


def sample(df, counts, caps, seed):
    """At most caps[attack] flows of each kind: draw 5% too many, then cut at random to the cap."""
    fractions = {a: min(1.0, 1.05 * caps[a] / n) for a, n in counts.items()}
    order = Window.partitionBy("attack").orderBy("_random")
    cap = F.create_map(*[F.lit(x) for pair in caps.items() for x in pair])[F.col("attack")]
    return (df.sampleBy("attack", fractions, seed).withColumn("_random", F.rand(seed))
              .withColumn("_place", F.row_number().over(order))
              .where(F.col("_place") <= cap).drop("_random", "_place"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default="data/raw_ids2018")
    ap.add_argument("--out", default="data/processed_ids2018")
    ap.add_argument("--counts", default="docs/processed_counts_ids2018.csv")
    ap.add_argument("--days", nargs="+", choices=DAYS, default=list(DAYS))
    ap.add_argument("--per-attack", type=int, default=100_000)
    ap.add_argument("--benign", type=int, default=500_000)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--driver-memory", default="3g")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName("prepare_ids2018").master("local[*]")
             .config("spark.driver.memory", args.driver_memory)
             .config("spark.sql.shuffle.partitions", "8").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    for day in args.days:
        paths = find_csvs(os.path.join(args.raw, day))
        if len(paths) != 1:
            raise SystemExit(f"Expected one CSV for {day} under {args.raw}, found {len(paths)}")
        df = spark.read.csv(paths[0], header=True)
        df = df.toDF(*our_names(df.columns))
        df = drop_wrong_dates(df, day)
        check_values(df, day)
        df = prepare(df)
        counts = attack_counts(df)
        if None in counts:
            raise SystemExit(f"{day}: {counts[None]:,} flows have a label that is not in LABELS")
        caps = {a: args.benign if a == "benign" else args.per_attack for a in counts}
        out = os.path.join(args.out, f"day={day}")
        sample(df, counts, caps, args.seed).write.mode("overwrite").parquet(out)
        kept = attack_counts(spark.read.parquet(out))
        rows = [dict(zip(COUNT_COLS, (day, a, n, kept.get(a, 0), caps[a], args.seed,
                                      datetime.date.today().isoformat())))
                for a, n in sorted(counts.items())]
        for r in rows:
            print(f"{day}  {r['attack']:<9} raw {r['raw_rows']:>10,}  kept {r['kept_rows']:>8,}")
            if r["kept_rows"] != min(r["raw_rows"], r["per_attack"]):
                raise SystemExit("Kept rows differ from the cap")
        save_counts(args.counts, day, rows)
    spark.stop()


if __name__ == "__main__":
    main()
