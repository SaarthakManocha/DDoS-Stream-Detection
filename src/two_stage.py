"""T28 and T29: the two-stage detector and its rivals. The rules are in docs/detector-plan.md; this is its version 2. Version 1 is under the tag detector-frozen.

Run, in this order, Kafka stopped (docker compose run --rm --no-deps spark python src/two_stage.py ...):
     check      columns, times and unreadable rows of the new files. No count per target or window, no detector
     count      20-02: flows, forward packets and sources per target and window, for 10 and for 60 seconds
     choose     on 20-02: the 24 settings of the detector and those of the rivals. One setting for both window lengths and every network
     develop    the detector with that setting, and all rivals, on 20-02. Development day, never proof
     test       CIC-IDS2017 and BOUN, once. Refuses to run without the tag detector-frozen-2 or when its report exists

A target is a destination address. All names of attacks and labels serve to find the calm period and to judge, never to detect.
"""
import argparse
import datetime
import itertools
import json
import os
import statistics
import sys

import numpy as np
import pandas as pd

DATA = "data/two_stage"
CHECK, CHOICE = "docs/results/new_networks_check.json", "docs/results/two_stage_choice_v2.json"
DEVELOPMENT, TEST = "docs/results/two_stage_development_v2.json", "docs/results/two_stage_test_v2.json"
T18, T26, T27 = "docs/results/watch_packets.json", "docs/results/local_cutoff.json", "docs/results/context_features.json"
TAG = "detector-frozen-2"

SIGNALS = {"F": "flows", "P": "packets", "S": "sources"}
SETS, MARGINS, LENGTHS = (("F", "P"), ("F",), ("P",)), (0, 0.25, 0.5, 0.75, 1, 1.25, 1.5, 2), ("20-02", "20-02_60s")
OWN_LEVEL, NETWORK_LEVEL, ENOUGH, MOST_SOURCES = 0.99, 0.999, 0.95, 1000
SEEDS = [42, 43, 44, 45, 46]
CUTS = ("99.9%", "99.99%", "max", "2 max", "5 max")  # of the scores in the last third of the calm period
# Every setting of the rivals, in the order that settles ties. Entropy: weight and margin. Learned: samples per tree or hidden units, and the cut-off.
RIVAL_SETTINGS = {"entropy": tuple(itertools.product((0.05, 0.13, 0.3), (0.01, 0.02, 0.05, 0.1, 0.2))),
                  "isolation_forest": tuple(itertools.product((256, 4096), CUTS)), "autoencoder": tuple(itertools.product((2, 3, 4), CUTS))}
# The values of the source (Ding, Savi, Siracusa: section 7.1.3), the library's defaults, and half of the 6 inputs. Reported as a second line.
UNSET = {"entropy": (0.13, 0.01), "isolation_forest": (256, "max"), "autoencoder": (3, "max")}
MOST_PER_HOUR = 10               # false alarms a rival's setting may give
# 20-02 must give this, computed separately before the code was changed: windows of the HTTP and the UDP flood, false alarms
GATE = {"setting": {"signals": ["F", "P"], "margin": 0.75, "in_a_row": 1}, "20-02": (377, 378, 49, 49, 1), "20-02_60s": (63, 64, 14, 14, 4)}
DRAWS, BLOCK = 1000, 300
FLOW_MODELS = ("xgboost", "random_forest", "logistic_regression")

IDS2017 = "data/raw_ids2017"
IDS_FILES = {"Monday-WorkingHours.pcap_ISCX.csv": 529_918, "Wednesday-workingHours.pcap_ISCX.csv": 692_703,
             "Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv": 225_745}
IDS_LABELS = {"BENIGN": "benign", "DoS Hulk": "hulk", "DoS GoldenEye": "goldeneye", "DDoS": "ddos", "DoS slowloris": "slowloris",
              "DoS Slowhttptest": "slowhttptest", "Heartbleed": "heartbleed"}
NOT_A_FLOOD = "heartbleed"
BOUN = "data/raw_boun/BOUN_DDoS dataset"
BOUN_FILES = {"boun_tcp": ("BOUN_TCP_Anon.csv", 9_335_605), "boun_udp": ("BOUN_UDP_Anon.csv", 8_047_335)}
BOUN_COLUMNS = ["Time", "Frame Number", "Frame_length", "Source_ip", "Destination_IP", "Source_Port", "Destination_Port", "SYN", "ACK", "RST", "TTL",
                "TCP_Protocol"]
# Start and end of every attack in seconds, from tables 1 and 2 of Erhan and Anarim 2020. The names are the published packets a second.
BOUN_ATTACKS = {"boun_tcp": {"tcp_1000": (80.22269, 102.20233), "tcp_1500": (180.17426, 203.08441), "tcp_2000": (279.97402, 301.79111),
                             "tcp_2500": (380.10981, 402.35755)},
                "boun_udp": {"udp_1000": (80.87054, 102.68198), "udp_1500": (180.94241, 203.55186), "udp_2000": (280.59444, 303.16265),
                             "udp_2500": (381.01394, 403.65057)}}
BOUN_CALM = 80
LEAST_SECONDS = 1  # a BOUN window with less of an attack in it counts neither for nor against
# seconds: length of a window. floods: the attacks that decide.
SETUP = {"20-02": {"seconds": 10, "victim": "172.31.69.25", "floods": ("http_flood", "udp_flood")},
         "20-02_60s": {"seconds": 60, "victim": "172.31.69.25", "floods": ("http_flood", "udp_flood")},
         "ids2017": {"seconds": 60, "victim": "192.168.10.50", "floods": ("hulk", "goldeneye", "ddos")},
         "boun_tcp": {"seconds": 10, "victim": "10.50.199.86", "floods": tuple(BOUN_ATTACKS["boun_tcp"])},
         "boun_udp": {"seconds": 10, "victim": "10.50.199.86", "floods": tuple(BOUN_ATTACKS["boun_udp"])}}


# ---------------------------------------------------------------- readers

def session():
    import final_detector as final
    spark = final.spark_session("two_stage")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    return spark


def ids_time():
    """Day first. Monday has seconds, the other files only minutes. A 12-hour clock without AM or PM: hours 1 to 7 are afternoon."""
    from pyspark.sql import functions as F
    t = F.to_timestamp(F.trim("timestamp"), "d/M/yyyy H:mm[:ss]")
    return F.when(F.hour(t).between(1, 7), t + F.expr("INTERVAL 12 HOURS")).otherwise(t)


def read_ids_file(spark, path):
    from pyspark.sql import functions as F
    from paper_models import FEATURES
    from prepare_data import clean_name, number
    df = spark.read.csv(path, header=True, encoding="ISO-8859-1")
    df = df.toDF(*[clean_name(c) for c in df.columns])
    names = F.create_map(*[F.lit(x) for pair in IDS_LABELS.items() for x in pair])
    wanted = {"source_ip", "destination_ip", "timestamp", "total_fwd_packets", "label", *FEATURES}
    if wanted - set(df.columns):
        raise SystemExit(f"{path}: missing columns {sorted(wanted - set(df.columns))}")
    return df.select(ids_time().cast("double").alias("time"), F.trim("destination_ip").alias("address"), F.trim("source_ip").alias("source"),
                     F.col("total_fwd_packets").cast("double").alias("packets"), F.trim("label").alias("label"), names[F.trim("label")].alias("attack"),
                     *[number(c) for c in FEATURES])


def read_ids(spark):
    flows = None
    for name in IDS_FILES:
        df = read_ids_file(spark, os.path.join(IDS2017, name))
        flows = df if flows is None else flows.unionByName(df)
    return flows


def read_boun(spark, name):
    """One row per packet. A packet to the victim between the published start and end of an attack is an attack packet."""
    from pyspark.sql import functions as F
    df = spark.read.csv(os.path.join(BOUN, BOUN_FILES[name][0]), header=True)
    if df.columns != BOUN_COLUMNS:
        raise SystemExit(f"{name}: columns {df.columns}")
    time, text = F.col("Time").cast("double"), lambda c: F.coalesce(F.trim(c), F.lit(""))
    attack = F.lit("benign")
    for kind, (first, last) in BOUN_ATTACKS[name].items():
        attack = F.when((F.trim("Destination_IP") == SETUP[name]["victim"]) & time.between(first, last), kind).otherwise(attack)
    return df.select(time.alias("time"), F.trim("Destination_IP").alias("address"), F.trim("Source_ip").alias("source"), F.lit(1.0).alias("packets"),
                     attack.alias("attack"), F.concat_ws("|", text("Source_Port"), text("Destination_Port"), text("TCP_Protocol")).alias("rest"))


def read_2018(spark, folder="data/raw_ids2018"):
    """20-02 as in T18, way B: a flow counts in the window of its end."""
    from pyspark.sql import functions as F
    import watch_crowd as w
    from prepare_data import clean_name, find_csvs
    path, = find_csvs(os.path.join(folder, "20-02"))
    df = spark.read.csv(path, header=True)
    df = df.toDF(*[clean_name(c) for c in df.columns])
    label, started = F.lower(F.trim("label")), w.event_time("20-02").cast("double")
    attack = F.when(label == "benign", "benign").when(F.length(label) > 0, F.when(F.col("protocol") == 17, "udp_flood").otherwise("http_flood"))
    return df.select((started + F.col("flow_duration").cast("double") / 1e6).cast("timestamp").cast("double").alias("time"), started.alias("started"),
                     F.trim("dst_ip").alias("address"), F.trim("src_ip").alias("source"), F.col("tot_fwd_pkts").cast("double").alias("packets"),
                     attack.alias("attack"))


def readable(flows, rows, name):
    from pyspark.sql import functions as F
    empty = lambda c: F.sum((F.coalesce(F.length(c), F.lit(0)) == 0).cast("int"))
    r = flows.agg(F.count("*").alias("rows"), F.sum(F.col("time").isNull().cast("int")).alias("times"), empty("address").alias("addresses"),
                  empty("source").alias("sources"), F.sum((~F.coalesce(F.col("packets") >= 0, F.lit(False))).cast("int")).alias("packet_counts"),
                  F.sum(F.col("attack").isNull().cast("int")).alias("labels")).first().asDict()
    if r["rows"] != rows or any(n for k, n in r.items() if k != "rows"):
        raise SystemExit(f"{name}: expected {rows} readable rows, found {r}")


def save_counts(flows, seconds, folder, packets_only=False):
    """Three tables: per target and window, per target, window and source, and the attacks. flows: time, address, source, packets, attack."""
    from pyspark.sql import functions as F
    started = F.col("started") if "started" in flows.columns else F.col("time")
    flows = flows.withColumn("start", (F.floor(F.col("time") / seconds) * seconds).cast("long"))
    number = F.countDistinct("rest") if packets_only else F.count("*")  # with BOUN a flow is one set of addresses, ports and protocol per window
    pairs = flows.groupBy("start", "address", "source").agg(number.alias("flows"), F.sum("packets").alias("packets"))
    pairs.write.mode("overwrite").parquet(os.path.join(folder, "sources"))
    spark = flows.sparkSession
    (spark.read.parquet(os.path.join(folder, "sources")).groupBy("start", "address")
     .agg(F.sum("flows").alias("flows"), F.sum("packets").alias("packets"), F.count("*").alias("sources"))
     .write.mode("overwrite").parquet(os.path.join(folder, "targets")))
    (flows.where("attack != 'benign'").groupBy("start", "address", "attack").agg(number.alias("flows"), F.sum("packets").alias("packets"),
                                                                              F.min(started).alias("first"))
     .write.mode("overwrite").parquet(os.path.join(folder, "attacks")))


def save_periods(folder, **periods):
    with open(os.path.join(folder, "periods.json"), "w") as f:
        json.dump(periods, f)


def count_2018(spark):
    from pyspark.sql import functions as F
    flows = read_2018(spark).cache()
    readable(flows, 7_948_748, "20-02")
    first, last, attack = flows.agg(F.min("started"), F.max("time"), F.min(F.when(F.col("attack") != "benign", F.col("started")))).first()
    for name in ("20-02", "20-02_60s"):
        seconds, folder = SETUP[name]["seconds"], os.path.join(DATA, name)
        save_counts(flows, seconds, folder)
        down = lambda t: int(t // seconds * seconds)
        save_periods(folder, calm=[down(first), down(attack)], test=[[down(attack), down(last) + seconds]])
    flows.unpersist()


def count_ids(spark):
    from pyspark.sql import functions as F
    seconds, out = SETUP["ids2017"]["seconds"], os.path.join(DATA, "ids2017")
    flows = read_ids(spark)
    readable(flows, sum(IDS_FILES.values()), "ids2017")
    save_counts(flows, seconds, out)
    days = flows.groupBy(F.floor(F.col("time") / 86400).alias("day")).agg(F.min("time"), F.max("time")).orderBy("day").collect()
    calm, *test = [[int(a // seconds * seconds), int(b // seconds * seconds) + seconds] for _, a, b in days]
    if len(test) != 2 or flows.where((F.col("time") < calm[1]) & (F.col("attack") != "benign")).count():
        raise SystemExit("Expected a Monday without attacks and two test days")
    save_periods(out, calm=calm, test=test)
    later = flows.where(F.col("time") >= calm[1])
    (later.withColumn("start", (F.floor(F.col("time") / seconds) * seconds).cast("long")).withColumn("row", F.monotonically_increasing_id())
     .drop("time", "label", "packets").write.mode("overwrite").parquet(os.path.join(out, "flows")))


def count_boun(spark, name):
    from pyspark.sql import functions as F
    packets, out = read_boun(spark, name).cache(), os.path.join(DATA, name)
    readable(packets, BOUN_FILES[name][1], name)
    save_counts(packets, SETUP[name]["seconds"], out, packets_only=True)
    last = packets.agg(F.max("time")).first()[0]
    save_periods(out, calm=[0, BOUN_CALM], test=[[BOUN_CALM, int(last // 10 * 10) + 10]])
    packets.unpersist()


# ---------------------------------------------------------------- stage 1: which target

def own_level(codes, values, addresses, windows, share=OWN_LEVEL):
    """The percentile of every address over all windows, empty ones as 0, with linear interpolation. codes: 0 to addresses - 1."""
    order = np.lexsort((values, codes))
    values, seen = values[order].astype(float), np.bincount(codes, minlength=addresses)
    ends, position = np.cumsum(seen), (windows - 1) * share
    low = int(np.floor(position))

    def at(i):  # value number i of the sorted list of all windows; the first ones are the empty windows
        place = i - (windows - seen)
        out = np.zeros(addresses)
        out[place >= 0] = values[(ends - seen + place)[place >= 0]]
        return out
    a, b = at(low), at(min(low + 1, windows - 1))
    return a + (position - low) * (b - a)


class Levels:
    """b_x(a) and c_x of the plan."""
    def __init__(self, calm, windows):
        codes, names = pd.factorize(calm["address"])
        self.windows = windows
        self.own = pd.DataFrame({x: own_level(codes, calm[c].to_numpy(), len(names), windows) for x, c in SIGNALS.items()}, index=names)
        self.network = {x: float(np.quantile(calm[c], NETWORK_LEVEL)) for x, c in SIGNALS.items()}

    def usual(self, addresses, x):
        return pd.Series(addresses).map(self.own[x]).fillna(0.0).to_numpy()

    def relative(self, table, x):
        c = self.network[x]
        return np.log2((table[SIGNALS[x]].to_numpy() + c) / (self.usual(table["address"].to_numpy(), x) + c))


def part(table, begin, end):
    return table[(table["start"] >= begin) & (table["start"] < end)]


class Learned:
    """Everything learned from the calm period: highest calm level m_x from its last third, then b and c again from all of it."""
    def __init__(self, targets, calm, seconds):
        begin, end = calm
        windows = (end - begin) // seconds
        self.middle, self.calm, self.seconds = begin + windows * 2 // 3 * seconds, calm, seconds
        early, late = part(targets, begin, self.middle), part(targets, self.middle, end)
        self.early_levels = Levels(early, windows * 2 // 3)
        self.highest = {x: float(self.early_levels.relative(late, x).max()) for x in SIGNALS}
        self.levels = Levels(part(targets, begin, end), windows)

    def limits(self, margin):
        return {x: m + margin for x, m in self.highest.items()}


def in_a_row(table, above, k, seconds):
    """True in the last of k neighbouring windows of one address that are all above."""
    if k == 1:
        return above
    if k != 2:
        raise ValueError(k)
    index = pd.MultiIndex.from_frame(table[["address", "start"]])
    before = pd.MultiIndex.from_arrays([table["address"], table["start"] - seconds])
    return above & before.isin(index[above])


def relatives(targets, learned):
    return {x: learned.levels.relative(targets, x) for x in SIGNALS}


def alerts(targets, relative, learned, setting):
    limits, out = learned.limits(setting["margin"]), np.zeros(len(targets), bool)
    for x in setting["signals"]:
        out |= in_a_row(targets, relative[x] > limits[x], setting["in_a_row"], learned.seconds)
    return out


# ---------------------------------------------------------------- stage 2: which sources

def causes(alerted, sources, limit_sources=MOST_SOURCES):
    """alerted: start, address, signal (a column name) and allowed. Returns the marked start, address, source, and what happened per alert.
    Sources are taken from the top until the rest is at or below allowed. More than limit_sources: none."""
    rows = alerted.merge(sources, on=["start", "address"])
    rows["value"] = np.where(rows["signal"] == "flows", rows["flows"], rows["packets"]).astype(float)
    rows = rows.sort_values(["start", "address", "value", "source"], ascending=[True, True, False, True])
    groups = rows.groupby(["start", "address"])["value"]
    before = groups.transform("sum") - (groups.cumsum() - rows["value"])  # traffic left before this source is taken
    rows = rows[(before > rows["allowed"]).to_numpy()]
    needed = rows.groupby(["start", "address"]).size().rename("needed")
    result = alerted.merge(needed.reset_index(), on=["start", "address"], how="left")
    result["needed"] = result["needed"].fillna(0).astype(int)
    rows = rows.merge(result.loc[result["needed"] <= limit_sources, ["start", "address"]], on=["start", "address"])
    return rows[["start", "address", "source"]], result


def second_stage(targets, relative, alert, learned, setting, sources):
    limits = learned.limits(setting["margin"])
    usable = [x for x in ("F", "P") if x in setting["signals"]]
    excess = np.column_stack([relative[x][alert] - limits[x] for x in usable])
    pick, chosen = excess.argmax(axis=1), targets.loc[alert, ["start", "address"]].reset_index(drop=True)
    allowed = np.column_stack([learned.levels.usual(chosen["address"].to_numpy(), x) for x in usable])
    chosen["signal"] = [SIGNALS[usable[i]] for i in pick]
    chosen["allowed"] = allowed[np.arange(len(chosen)), pick]
    return causes(chosen, sources)


# ---------------------------------------------------------------- rivals

def counting(targets, calm, seconds, column):
    """T15's and T18's rule on any window length: above mean + 3 standard deviations of the address's own calm windows (an unknown address skips
    this) and above the 99.9th percentile of all calm values."""
    import watch_crowd as w
    windows, table = (calm[1] - calm[0]) // seconds, part(targets, *calm)
    x = table[column].astype(float)
    grouped = pd.DataFrame({"x": x, "xx": x * x}).groupby(table["address"].to_numpy()).sum() / windows
    own = grouped["x"] + w.SIGMAS * np.sqrt(np.maximum(grouped["xx"] - grouped["x"] ** 2, 0))
    limit, values = float(np.quantile(x, w.PERCENTILE)), targets[column].to_numpy()
    own = targets["address"].map(own).to_numpy()
    return (np.isnan(own) | (values > own)) & (values > limit), limit


def entropy_alarms(targets, weight, margin):
    """{window: alarm}. Normalised entropy of the destinations' packets. An alarm freezes the average and with it the limit. One target alone: 0."""
    table = targets[targets["packets"] > 0]
    share = table["packets"] / table.groupby("start")["packets"].transform("sum")
    grouped = (-share * np.log2(share)).groupby(table["start"])
    entropy, several = grouped.sum().sort_index(), grouped.size().sort_index()
    entropy = entropy.where(several > 1, 0.0) / np.log2(several.clip(lower=2))
    average, out = None, {}
    for start, h in entropy.items():
        out[start] = average is not None and h < average - margin
        if not out[start]:
            average = h if average is None else weight * h + (1 - weight) * average
    return out


def cut_off(scores, cut):
    top = {"99.9%": 99.9, "99.99%": 99.99}
    return float(np.percentile(scores, top[cut])) if cut in top else float(scores.max()) * {"max": 1, "2 max": 2, "5 max": 5}[cut]


def learned_rivals(targets, learned, wanted):
    """wanted: {rival: settings}. {(rival, setting): {seed: flags}}. Fitted on the first two thirds of the calm period, cut-off from its last third."""
    from sklearn.ensemble import IsolationForest
    from sklearn.neural_network import MLPRegressor
    from sklearn.preprocessing import StandardScaler
    x = np.column_stack([*[np.log1p(targets[c].to_numpy(float)) for c in SIGNALS.values()],
                         *[learned.early_levels.relative(targets, s) for s in SIGNALS]])
    start = targets["start"].to_numpy()
    early, late = (start >= learned.calm[0]) & (start < learned.middle), (start >= learned.middle) & (start < learned.calm[1])
    scaler = StandardScaler().fit(x[early])
    z, out = scaler.transform(x), {(rival, tuple(s)): {} for rival, settings in wanted.items() for s in settings}
    for seed in SEEDS:
        for rival, size in dict.fromkeys((rival, setting[0]) for rival, setting in out):
            if rival == "isolation_forest":
                score = -IsolationForest(max_samples=min(size, int(early.sum())), random_state=seed, n_jobs=4).fit(x[early]).score_samples(x)
            else:
                coder = MLPRegressor(hidden_layer_sizes=(size,), random_state=seed).fit(z[early], z[early])
                score = ((coder.predict(z) - z) ** 2).mean(axis=1)
            for key in out:
                if key[0] == rival and key[1][0] == size:
                    out[key][seed] = score > cut_off(score[late], key[1][1])
        print(f"  learned rivals, seed {seed} done", flush=True)
    return out


# ---------------------------------------------------------------- judging

class Judge:
    """Windows and flows of one data set. attacks: start, address, attack, first."""
    def __init__(self, name, attacks, periods):
        setup = SETUP[name]
        self.seconds, self.victim, self.floods, self.test = setup["seconds"], setup["victim"], setup["floods"], periods["test"]
        self.attacks = attacks[(attacks["address"] == self.victim) & (attacks["attack"] != NOT_A_FLOOD)]
        times = BOUN_ATTACKS.get(name, {})
        inside = [min(s + self.seconds, times[a][1]) - max(s, times[a][0]) if a in times else self.seconds
                  for s, a in zip(self.attacks["start"], self.attacks["attack"])]
        enough = np.array(inside) >= LEAST_SECONDS
        if set(self.floods) - set(self.attacks["attack"]):
            raise SystemExit(f"{name}: no windows for {set(self.floods) - set(self.attacks['attack'])}")
        self.hours = sum(b - a for a, b in self.test) / 3600
        self.windows = {a: set(x["start"]) for a, x in self.attacks[enough].groupby("attack")}
        self.flood_windows = set().union(*(self.windows[a] for a in self.floods))
        self.right = set().union(*self.windows.values())
        self.uncounted = set(self.attacks["start"][~enough]) - self.right
        length, starts = max(BLOCK, self.seconds), []
        for a, b in self.test:
            starts += [(s, min(s + length, b)) for s in range(a, b, length)]
        self.blocks = starts

    def in_test(self, start):
        start, out = np.asarray(start), np.zeros(len(start), bool)
        for a, b in self.test:
            out |= (start >= a) & (start < b)
        return out

    def by_window(self, starts, addresses=None):
        """starts (and addresses) of all alerts. Without addresses: alarms of a method that names no target."""
        keep = self.in_test(starts)
        starts = np.asarray(starts)[keep]
        to_victim = np.ones(len(starts), bool) if addresses is None else np.asarray(addresses)[keep] == self.victim
        counts = ~(to_victim & np.isin(starts, list(self.uncounted)))
        starts, to_victim = starts[counts], to_victim[counts]
        hits = set(starts[to_victim]) & self.right
        wrong = starts[~(to_victim & np.isin(starts, list(self.right)))]
        out = {"attacks": {}, "false_alarms": len(wrong), "false_alarms_per_hour": len(wrong) / self.hours,
               "false_alarms_on_the_victim": int(len(wrong) - (~to_victim).sum()) if addresses is not None else None, "scored_hours": self.hours,
               "alerts_not_counted": int((~counts).sum())}
        for a, windows in self.windows.items():
            caught, first = windows & hits, float(self.attacks.loc[self.attacks["attack"] == a, "first"].min())
            out["attacks"][a] = {"windows": len(windows), "caught": len(caught), "share": len(caught) / len(windows), "decides": a in self.floods,
                                 "seconds_to_first_alert": min(caught) + self.seconds - first if caught else None}
        caught = self.flood_windows & hits
        out["floods"] = {"windows": len(self.flood_windows), "caught": len(caught), "share": len(caught) / len(self.flood_windows)}
        out["_blocks"] = {"floods": [self.per_block(self.flood_windows), self.per_block(caught)], "false": self.per_block(wrong),
                          **{a: [self.per_block(x), self.per_block(x & hits)] for a, x in self.windows.items()}}
        return out

    def per_block(self, starts, weights=None):
        edges = np.array([a for a, _ in self.blocks])
        starts = np.asarray(sorted(starts) if isinstance(starts, set) else starts, dtype="int64")
        return np.bincount(np.searchsorted(edges, starts, side="right") - 1, weights=weights, minlength=len(edges)).astype(float)

    def by_flow(self, flows, flagged):
        attack = flows["attack"].to_numpy() != "benign"
        cells = {"tp": attack & flagged, "fn": attack & ~flagged, "fp": ~attack & flagged, "tn": ~attack & ~flagged}
        there = ~attack & (flows["address"] == self.victim).to_numpy()
        out = {k: int(x.sum()) for k, x in cells.items()}
        out["balanced_accuracy"] = (out["tp"] / attack.sum() + out["tn"] / (~attack).sum()) / 2
        out["caught_by_attack"] = {a: {"flows": len(x), "caught": int(x.sum())} for a, x in pd.Series(flagged[attack]).groupby(flows["attack"].to_numpy()[attack])}
        out["benign_to_the_victim"] = {"flows": int(there.sum()), "flagged": int(flagged[there].sum())}
        out["_blocks"] = {k: self.per_block(flows["start"].to_numpy()[x]) for k, x in cells.items()}
        return out

    def ranges(self, result):
        """95% ranges: whole 5-minute blocks drawn again. A draw without the attack in it is left out of that attack's share."""
        draws = np.random.default_rng(SEEDS[0]).multinomial(len(self.blocks), np.full(len(self.blocks), 1 / len(self.blocks)), DRAWS)
        middle = lambda x: [float(v) for v in np.nanpercentile(x, [2.5, 97.5])] if np.isfinite(x).any() else None
        out = {}
        with np.errstate(divide="ignore", invalid="ignore"):
            if "_blocks" in result:
                b = result["_blocks"]
                hours = np.array([(y - x) / 3600 for x, y in self.blocks])
                out = {"share": {a: middle((draws @ v[1]) / (draws @ v[0])) for a, v in b.items() if a != "false"},
                       "false_alarms_per_hour": middle((draws @ b["false"]) / (draws @ hours))}
            if "_blocks" in result.get("flows", {}):
                tp, fn, fp, tn = (draws @ result["flows"]["_blocks"][k] for k in ("tp", "fn", "fp", "tn"))
                out["balanced_accuracy"] = middle((tp / (tp + fn) + tn / (tn + fp)) / 2)
        return out


def clean(x):
    """Without the counts per block, which only the ranges need."""
    return {k: clean(v) for k, v in x.items() if k != "_blocks"} if isinstance(x, dict) else x


def spread(values):
    return {"median": statistics.median(values), "lowest": min(values), "highest": max(values)}


def over_seeds(runs):
    """runs: {seed: result}. Medians of what the verdicts and tables use."""
    of, runs = lambda pick: spread([pick(r) for r in runs.values()]), {s: clean(r) for s, r in runs.items()}
    any_run, out = next(iter(runs.values())), {}
    if "floods" in any_run:
        out = {"floods": {"windows": any_run["floods"]["windows"], "caught": of(lambda r: r["floods"]["caught"])},
               "attacks": {a: {"windows": x["windows"], "caught": of(lambda r: r["attacks"][a]["caught"])} for a, x in any_run["attacks"].items()},
               "false_alarms": of(lambda r: r["false_alarms"]), "false_alarms_per_hour": of(lambda r: r["false_alarms_per_hour"])}
    if "flows" in any_run:
        out["flows"] = {k: of(lambda r: r["flows"][k]) for k in ("fp", "fn", "balanced_accuracy")}
        out["flows"]["benign_to_the_victim_flagged"] = of(lambda r: r["flows"]["benign_to_the_victim"]["flagged"])
    return {**out, "seeds": {str(s): r for s, r in runs.items()}}


# ---------------------------------------------------------------- runs

def load(name):
    folder = os.path.join(DATA, name)
    with open(os.path.join(folder, "periods.json")) as f:
        periods = json.load(f)
    targets = pd.read_parquet(os.path.join(folder, "targets")).sort_values(["start", "address"]).reset_index(drop=True)
    return targets, pd.read_parquet(os.path.join(folder, "attacks")), periods


def flows_2018(seconds):
    """T26's and T27's test flows of 20-02, with their source and the window of their end."""
    flows = pd.read_parquet("data/context/flows_20-02.parquet", columns=["timestamp", "destination_ip", "protocol", "is_attack", "start"])
    prepared = pd.read_parquet("data/processed_ids2018/day=20-02", columns=["timestamp", "source_ip"])
    if len(flows) != len(prepared) or (flows["timestamp"].to_numpy() != prepared["timestamp"].to_numpy()).any():
        raise SystemExit("The prepared flows are not in the order of T27")
    import local_cutoff as lc
    time = lc.event_time("20-02", flows["timestamp"])
    attack = np.where(flows["is_attack"] == 0, "benign", np.where(flows["protocol"] == 17, "udp_flood", "http_flood"))
    test = (time >= time[flows["is_attack"] == 1].min()).to_numpy()
    out = pd.DataFrame({"start": flows["start"] // seconds * seconds, "address": flows["destination_ip"], "source": prepared["source_ip"].str.strip(),
                        "attack": attack})
    return out[test].reset_index(drop=True), test


def member(flows, table, columns):
    return pd.MultiIndex.from_frame(flows[columns]).isin(pd.MultiIndex.from_frame(table[columns]))


def run_all(name, choice, flows=None):
    """The detector and every rival that works on windows, on one data set. flows: also one answer per flow."""
    targets, attacks, periods = load(name)
    setting, rivals = choice["setting"], {r: tuple(s) for r, s in choice["rivals"].items()}
    judge, learned = Judge(name, attacks, periods), Learned(targets, periods["calm"], SETUP[name]["seconds"])
    print(f"{name}: {len(targets):,} targets and windows", flush=True)
    short = name in BOUN_FILES

    def result(flags, flow_flags=None):
        x = targets[flags]
        r = judge.by_window(x["start"].to_numpy(), x["address"].to_numpy())
        if flows is not None:
            r["flows"] = judge.by_flow(flows, member(flows, x, ["start", "address"]) if flow_flags is None else flow_flags)
        return r

    def finished(r):
        return {**clean(r), **({} if short else {"range_95": judge.ranges(r)})}

    relative = relatives(targets, learned)
    alert = alerts(targets, relative, learned, setting)
    tested = alert & judge.in_test(targets["start"])
    sources = pd.read_parquet(os.path.join(DATA, name, "sources"))
    marked, happened = second_stage(targets, relative, tested, learned, setting, sources)
    right = (happened["address"] == judge.victim) & happened["start"].isin(judge.right)
    ours = finished(result(tested, None if flows is None else member(flows, marked, ["start", "address", "source"])))
    counted = ~((happened["address"] == judge.victim) & happened["start"].isin(judge.uncounted))
    ours["limits"], ours["network_levels"] = learned.limits(setting["margin"]), learned.levels.network
    ours["level_of_the_victim"] = {x: float(learned.levels.usual([judge.victim], x)[0]) for x in SIGNALS}
    ours["stage_2"] = {kind: {"alerts": len(x), "by_signal": x["signal"].value_counts().to_dict(), "no_source_needed": int((x["needed"] == 0).sum()),
                              "many_sources": int((x["needed"] > MOST_SOURCES).sum()), "median_sources_needed": float(x["needed"].median()) if len(x) else None}
                       for kind, x in (("right_alerts", happened[right]), ("false_alarms", happened[~right & counted]))}
    out = {"calm_windows": learned.levels.windows, "blocks_drawn_again": None if short else len(judge.blocks), "methods": {"two_stage": ours}}
    for column in ("flows", "packets"):
        flags, limit = counting(targets, periods["calm"], SETUP[name]["seconds"], column)
        out["methods"][f"counting_{column}"] = {**finished(result(flags)), "limit": limit}
    for label, setting in (("entropy", rivals["entropy"]), ("entropy_unset", UNSET["entropy"])):
        alarms = entropy_alarms(targets, *setting)
        out["methods"][label] = {**finished(judge.by_window([s for s, x in alarms.items() if x])), "setting": setting}
    learned_names = ("isolation_forest", "autoencoder")
    flags = learned_rivals(targets, learned, {r: dict.fromkeys((rivals[r], UNSET[r])) for r in learned_names})
    for rival in learned_names:
        for label, setting in ((rival, rivals[rival]), (f"{rival}_unset", UNSET[rival])):
            runs = {s: result(f) for s, f in flags[rival, setting].items()}
            out["methods"][label] = {**over_seeds(runs), "setting": setting}
            if not short:
                out["methods"][label]["range_95_seed_42"] = judge.ranges(runs[SEEDS[0]])
    return out, judge


def add_flow_models(out, judge, flows, answers):
    """answers: {model: {seed: flags}}. They judge single flows, so they have no result per window."""
    for model, by_seed in answers.items():
        runs = {s: {"flows": judge.by_flow(flows, f)} for s, f in by_seed.items()}
        out["methods"][model] = {**over_seeds(runs), "range_95_seed_42": judge.ranges(runs[SEEDS[0]])}


def save(path, report):
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), **report}
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(report, f, indent=1)
        f.write("\n")
    print(f"Saved {path}")


def settings_table(name):
    """The detector's 24 rows and the rows of the rivals for one window length. Rivals with seeds: medians."""
    targets, attacks, periods = load(name)
    judge, learned = Judge(name, attacks, periods), Learned(targets, periods["calm"], SETUP[name]["seconds"])
    relative, rows = relatives(targets, learned), []

    def judged(flags):
        x = targets[flags]
        return judge.by_window(x["start"].to_numpy(), x["address"].to_numpy())

    def row(results):
        middle = lambda pick: statistics.median(pick(r) for r in results)
        return {**{a: {"windows": results[0]["attacks"][a]["windows"], **{k: middle(lambda r: r["attacks"][a][k]) for k in ("caught", "share")}}
                   for a in judge.floods}, **{k: middle(lambda r: r[k]) for k in ("false_alarms", "false_alarms_per_hour")}}
    for signals, margin in itertools.product(SETS, MARGINS):
        setting = {"signals": list(signals), "margin": margin, "in_a_row": 1}
        rows.append({**setting, **row([judged(alerts(targets, relative, learned, setting))])})
    rivals = {"entropy": [{"setting": s, **row([judge.by_window([w for w, x in entropy_alarms(targets, *s).items() if x])])} for s in RIVAL_SETTINGS["entropy"]]}
    flags = learned_rivals(targets, learned, {r: RIVAL_SETTINGS[r] for r in ("isolation_forest", "autoencoder")})
    for (rival, setting), by_seed in flags.items():
        rivals.setdefault(rival, []).append({"setting": setting, **row([judged(f) for f in by_seed.values()])})
    return {"calm_windows": learned.levels.windows, "highest_calm_level": learned.highest, "network_levels": learned.levels.network, "rows": rows, "rivals": rivals}


def shares(pair, floods=SETUP["20-02"]["floods"]):
    return [r[f]["share"] for r in pair for f in floods]


def both(pair, what="false_alarms"):
    return sum(r[what] for r in pair)


def best(short, long):
    """The plan's choice over both window lengths. Without a row that reaches 95% everywhere: the highest smallest share, then the same order."""
    pairs = list(zip(short, long))
    good = [p for p in pairs if min(shares(p)) >= ENOUGH]
    top = max(min(shares(p)) for p in pairs)
    pick = min(good or [p for p in pairs if min(shares(p)) == top], key=lambda p: (both(p), -p[0]["margin"]))[0]
    return {k: pick[k] for k in ("signals", "margin", "in_a_row")}, bool(good)


def best_rival(short, long):
    """At most 10 false alarms an hour at both lengths: the highest mean share, then fewer false alarms, then the first. None: the fewest false alarms."""
    pairs = list(zip(short, long))
    quiet = [p for p in pairs if max(r["false_alarms_per_hour"] for r in p) <= MOST_PER_HOUR]
    pick = min(quiet, key=lambda p: (-round(sum(shares(p)) / 4, 12), both(p))) if quiet else min(pairs, key=both)
    return pick[0]["setting"], bool(quiet)


def gate(setting, tables):
    """What differs from the numbers the plan expects."""
    wrong = [] if setting == GATE["setting"] else [f"setting {setting}"]
    for name in LENGTHS:
        r = next(r for r in tables[name]["rows"] if {k: r[k] for k in GATE["setting"]} == GATE["setting"])
        found = (r["http_flood"]["caught"], r["http_flood"]["windows"], r["udp_flood"]["caught"], r["udp_flood"]["windows"], r["false_alarms"])
        if found != GATE[name]:
            wrong.append(f"{name}: {found}, expected {GATE[name]}")
    return wrong


def choose(args):
    from concurrent.futures import ProcessPoolExecutor
    with ProcessPoolExecutor(len(LENGTHS)) as pool:
        tables = dict(zip(LENGTHS, pool.map(settings_table, LENGTHS)))
    short, long = (tables[n] for n in LENGTHS)
    setting, reached = best(short["rows"], long["rows"])
    rivals = {r: best_rival(short["rivals"][r], long["rivals"][r]) for r in RIVAL_SETTINGS}
    wrong = gate(setting, tables)
    save(CHOICE, {"status": "development day, chosen on 20-02 with 10- and 60-second windows together", "setting": setting,
                  "reaches_95_percent_everywhere": reached, "rivals": {r: s for r, (s, _) in rivals.items()},
                  "rivals_stay_under_10_false_alarms_per_hour": {r: q for r, (_, q) in rivals.items()}, "differs_from_the_plan": wrong, "tables": tables})
    text = lambda r: f"http {r['http_flood']['caught']}/{r['http_flood']['windows']} udp {r['udp_flood']['caught']}/{r['udp_flood']['windows']} false {r['false_alarms']:,}"
    for a, b in zip(short["rows"], long["rows"]):
        print(f"{'+'.join(a['signals']):<4} d {a['margin']:<5}| 10 s {text(a)} | 60 s {text(b)}")
    for rival in RIVAL_SETTINGS:
        for a, b in zip(short["rivals"][rival], long["rivals"][rival]):
            print(f"{rival} {a['setting']} | 10 s {text(a)} | 60 s {text(b)}")
    print("Chosen:", setting, "| 95% everywhere:", reached, "| rivals:", rivals)
    print("GATE:", "holds" if not wrong else f"FAILS {wrong}")


def chosen():
    with open(CHOICE) as f:
        choice = json.load(f)
    return {k: choice[k] for k in ("setting", "rivals")}


def develop(args):
    report = {"status": "development day: the detector was set on this day, so nothing here is proof", **chosen(), "data": {}}
    for name in LENGTHS:
        flows, test = flows_2018(SETUP[name]["seconds"])
        out, judge = run_all(name, report, flows)
        if name == "20-02":
            check_old(out["methods"])
            saved = {m: {s: np.load(f"data/local_cutoff/20-02/{m}_{s}.npy")[test] > 0 for s in SEEDS} for m in FLOW_MODELS}
            add_flow_models(out, judge, flows, saved)
            with open(T26) as f:
                old = json.load(f)["days"]["20-02"]["models"]
            for m in FLOW_MODELS:
                if any(out["methods"][m]["flows"][k]["median"] != old[m]["old"][k]["median"] for k in ("fp", "fn")):
                    raise SystemExit(f"{m}: not T26's numbers")
        report["data"][name] = out
    save(DEVELOPMENT, report)
    show(report)


def check_old(methods):
    """Both counting rules must give T18's windows and false alarms, and T27's answers per flow."""
    with open(T18) as f:
        b = json.load(f)["ways"]["B"]
    with open(T27) as f:
        per_flow = json.load(f)["days"]["20-02"]["counting_rules"]
    for c in ("flows", "packets"):
        r = methods[f"counting_{c}"]
        found = [round(r["limit"], 3), r["false_alarms"], *[r["attacks"][f][k] for f in ("http_flood", "udp_flood") for k in ("windows", "caught")],
                 r["flows"]["fp"], r["flows"]["fn"]]
        wanted = [b["limits"][c], b["false_alarms"][c]["count"], *[b["floods"][f][c][k] for f in ("http_flood", "udp_flood") for k in ("windows", "caught")],
                  per_flow[c]["fp"], per_flow[c]["fn"]]
        if found != wanted:
            raise SystemExit(f"Counting {c}: {found}, but T18 and T27 had {wanted}")
    print("Counting rules as in T18 and T27", flush=True)


def show(report):
    middle = lambda x: x["median"] if isinstance(x, dict) else x
    for name, data in report["data"].items():
        for method, r in data["methods"].items():
            text = " ".join(f"{a} {middle(x['caught'])}/{x['windows']}" for a, x in r.get("attacks", {}).items())
            flows = r.get("flows")
            print(f"{name:<10} {method:<23} {text} | false {middle(r.get('false_alarms'))}"
                  + (f" | per flow: false {middle(flows['fp'])} missed {middle(flows['fn'])} balanced {middle(flows['balanced_accuracy']):.4f}" if flows else ""))


# ---------------------------------------------------------------- the single test run

def tag_is_set(git=".git"):
    if os.path.exists(os.path.join(git, "refs", "tags", TAG)):
        return True
    packed = os.path.join(git, "packed-refs")
    if not os.path.exists(packed):
        return False
    with open(packed) as f:
        return any(line.strip().endswith(f"refs/tags/{TAG}") for line in f)


def network(data, names, method):
    """Flood windows caught, all flood windows and false alarms of one network. The two BOUN recordings count as one."""
    middle, rows = lambda x: x["median"] if isinstance(x, dict) else x, [data[n]["methods"][method] for n in names]
    return {"windows": sum(r["floods"]["windows"] for r in rows), "caught": sum(middle(r["floods"]["caught"]) for r in rows),
            "false_alarms": sum(middle(r["false_alarms"]) for r in rows)}


def verdicts(data):
    networks = {"ids2017": ["ids2017"], "boun": ["boun_tcp", "boun_udp"]}
    table = {m: {n: network(data, names, m) for n, names in networks.items()} for m in ("two_stage", "counting_flows", "isolation_forest", "autoencoder")}
    ours = table["two_stage"]

    def better(other):
        pairs = [(ours[n], table[other][n]) for n in networks]
        return (all(a["caught"] >= b["caught"] and a["false_alarms"] <= b["false_alarms"] for a, b in pairs)
                and any(a["caught"] > b["caught"] or a["false_alarms"] < b["false_alarms"] for a, b in pairs))
    works = {n: bool(ours[n]["caught"] >= 0.9 * ours[n]["windows"] and ours[n]["false_alarms"] <= table["counting_flows"][n]["false_alarms"]) for n in networks}
    learned = {r: better(r) for r in ("isolation_forest", "autoencoder")}
    return {"numbers": table, "works_on_a_new_network": works, "better_than_counting_flows": better("counting_flows"),
            "better_than_the_learned_rivals": all(learned.values()), "better_than_each_learned_rival": learned}


def ids_models(spark):
    from pyspark.ml import PipelineModel
    from paper_models import FEATURES
    import final_detector as final
    path = os.path.join(DATA, "ids2017", "flows")
    flows = pd.read_parquet(path, columns=["row", "start", "address", "source", "attack"]).sort_values("row").reset_index(drop=True)
    table, answers = spark.read.parquet(path).select("row", *FEATURES).repartition(8).cache(), {}
    for model in FLOW_MODELS:
        answers[model] = {}
        for seed in SEEDS:
            found = PipelineModel.load(os.path.join(final.PAPER_FOLDER, "unseen_day", str(seed), model)).transform(table).select("row", "prediction").toPandas()
            found = found.sort_values("row")
            if (found["row"].to_numpy() != flows["row"].to_numpy()).any():
                raise SystemExit("Flows lost while scoring")
            answers[model][seed] = found["prediction"].to_numpy() == 1
    # Heartbleed is no flood: its flows are traffic like any other, but no answer about them is judged.
    keep = (flows["attack"] != NOT_A_FLOOD).to_numpy()
    return flows[keep].reset_index(drop=True), {m: {s: x[keep] for s, x in y.items()} for m, y in answers.items()}


def test(args):
    if not tag_is_set():
        raise SystemExit(f"No tag {TAG}: the test files stay closed")
    if os.path.exists(TEST):
        raise SystemExit(f"{TEST} exists: the test is run once")
    spark = session()
    count_ids(spark)
    for name in BOUN_FILES:
        count_boun(spark, name)
    flows, answers = ids_models(spark)
    spark.stop()
    report = {"status": "test, one run after the tag", **chosen(), "data": {}}
    for name in ("ids2017", *BOUN_FILES):
        report["data"][name], judge = run_all(name, report, flows if name == "ids2017" else None)
        if name == "ids2017":
            add_flow_models(report["data"][name], judge, flows, answers)
    report["verdicts"] = verdicts(report["data"])
    save(TEST, report)
    show(report)
    print(json.dumps(report["verdicts"], indent=1))


# ---------------------------------------------------------------- the two steps before

def check(args):
    """Only columns, times and unreadable rows."""
    from pyspark.sql import functions as F
    spark, out = session(), {}
    clock = lambda t: datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    empty = lambda c: F.sum((F.coalesce(F.length(c), F.lit(0)) == 0).cast("int"))
    bad = lambda c: F.sum((~F.coalesce(F.col(c) >= 0, F.lit(False))).cast("int"))
    basic = [F.count("*").alias("rows"), F.sum(F.col("time").isNull().cast("int")).alias("unreadable_times"), F.min("time").alias("first"),
             F.max("time").alias("last"), empty("address").alias("without_destination"), empty("source").alias("without_source")]
    for name, rows in IDS_FILES.items():
        df = read_ids_file(spark, os.path.join(IDS2017, name))
        r = df.agg(*basic, bad("packets").alias("unreadable_or_negative_packets"), bad("flow_duration").alias("unreadable_or_negative_durations"),
                   F.sum(F.col("attack").isNull().cast("int")).alias("unknown_labels")).first().asDict()
        out[name] = {**r, "first": clock(r["first"]), "last": clock(r["last"]), "as_expected": r["rows"] == rows}
    for name, (file, rows) in BOUN_FILES.items():
        r = read_boun(spark, name).drop("attack").agg(*basic).first().asDict()
        out[file] = {**r, "as_expected": r["rows"] == rows}
    spark.stop()
    save(CHECK, {"what": "columns, times and unreadable rows only, read before the tag " + TAG, "files": out})
    print(json.dumps(out, indent=1))


def count(args):
    spark = session()
    count_2018(spark)
    spark.stop()


STEPS = {"check": check, "count": count, "choose": choose, "develop": develop, "test": test}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=list(STEPS))
    args = ap.parse_args()
    STEPS[args.step](args)


if __name__ == "__main__":
    main()
