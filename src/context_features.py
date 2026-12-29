"""T27: give the models context, that is how much traffic the target of a flow gets. The last experiment of phase 2.

Run, in this order, Kafka stopped (docker compose run --rm --no-deps spark python src/context_features.py ...):
     windows --day 01-12   counts flows and forward packets per target and 10-second window on the whole raw files. Also for 03-11 and 20-02
     join --day 01-12      gives every prepared flow the three context values of its window. Also for 03-11 and 20-02
     try                   the whole path on 01-12 only, earliest 70% against latest 30%, seed 42. Not a result
     train                 context only, and flow with context, 5 seeds, on all of 01-12
     score                 those models on 03-11 and 20-02
     rules                 the two counting rules as an answer per flow, 20-02 only
     evaluate              the report, the three answers and the figure. Reads what the steps before saved, trains nothing
     figure                the figure alone, from the report

HONEST STATUS: a repair on a known case. The idea comes from 20-02, which has been seen. And on 01-12 and 03-11 nearly all attack flows go to one
address and almost no benign flow does, so "many flows to this target" is almost the label itself there: a near-perfect 03-11 proves little.

The three context values, of the flow's destination and the 10-second window in which the flow ends (start + duration, T18's way B):
log(1 + flows), log(1 + forward packets), and the share of all flows of that window that go to this destination. They are known only when the window
is over, so such a model answers up to 10 seconds after the flow's end.

What the rules in docs/handoff.md (2026-12-29, T27) leave open was decided here, before the first run on 03-11 or 20-02:
- Flow only (F) is not trained again: the paper's Logistic Regression and XGBoost with the paper's 20 columns are T23's models, seeds 42 to 46, and
  T26 saved their scores. evaluate stops unless they give T26's numbers again. Context only (C) and both (FC) go through the same function
  (paper_models.run): same filling, scaling, class weights and settings. The order of the training rows differs from F's.
- A flow is counted in its own window. Labels are not read when counting.
- A flow with a negative or unreadable duration counts in the window of its start; a negative or unreadable packet count counts as 0 packets. How
  many there are is reported. An unreadable time or a missing address stops the script.
- Test and calibration flows are T26's, unchanged. Some calibration flows of 20-02 start in the calm period and end after the flood began, so their
  context already holds attack traffic. They are counted and reported, not removed.
- Both counting rules are dated way B, like the context. Limits as in T18: the calm period of 20-02's whole raw file. A flow is flagged if the window
  of its end is flagged for its destination. The rules have no seed: one number each. "Either one" is left out, the rules name two.
- 03-11 has no calm period, so there is no counting rule to compare with on that day.
- All three answers use the usual cut-off and balanced accuracy from the raw counts, not rounded. Seeds are compared in pairs (42 with 42) and a tie is
  no win. "No harm" compares the two medians.
- The attacked address of 03-11 is the target of most attack flows among the test flows.
- UDP flood of 20-02: attack flows with protocol 17, as in T26's udp step.
- The medians of the context values per day and kind of flow are printed to explain the result. They decide nothing.
"""
import argparse
import datetime
import json
import os
import statistics
import sys

import numpy as np
import pandas as pd

import detector as d
import final_detector as final
import local_cutoff as lc
import watch_crowd as w
import watch_packets as wp
from paper_models import FEATURES
from prepare_data import clean_name, find_csvs

DATA = "data/context"
MODELS = "data/models/context"
T26, T18 = "docs/results/local_cutoff.json", "docs/results/watch_packets.json"
RAW_FLOWS = {"01-12": 50_063_112, "03-11": 20_364_525, "20-02": 7_948_748}
FOLDERS = {"01-12": final.OURS, **lc.FOLDERS}
CONTEXT = ["target_flows_log", "target_packets_log", "target_share"]
SETS = {"F": FEATURES, "C": CONTEXT, "FC": [*FEATURES, *CONTEXT]}
WHICH = ("logistic_regression", "xgboost")
RULES = ("flows", "packets")
HARM = 0.005
CUTS = ("usual", "local")
STATUS = ("a repair on a known case: the idea comes from 20-02, which has been seen. On 03-11 the target address is almost the label itself, "
          "so a near-perfect result there proves little")


def session():
    spark = final.spark_session("context_features")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    return spark


def date_flows(df, day, address, duration, packets):
    """started, ended, address, packets and what had to be repaired. The same expression for raw and prepared flows, or a flow at the edge of a
    window could land in two different ones."""
    from pyspark.sql import functions as F
    seconds, count = F.col(duration).cast("double") / 1e6, F.col(packets).cast("double")
    fine, counted = F.coalesce(seconds >= 0, F.lit(False)), F.coalesce(count >= 0, F.lit(False))
    started = w.event_time(day)
    return (df.withColumn("started", started).withColumn("address", F.trim(address))
            .withColumn("ended", (F.col("started").cast("double") + F.when(fine, seconds).otherwise(0.0)).cast("timestamp"))
            .withColumn("packets", F.when(counted, count).otherwise(0.0))
            .withColumn("no_duration", (~fine).cast("int")).withColumn("no_packets", (~counted).cast("int"))
            .withColumn("start", F.floor(F.unix_micros("ended") / (w.SECONDS * 1_000_000)) * w.SECONDS))


def read_raw(spark, folder, day):
    """Every raw flow, each file read by its own header. No label is read."""
    from pyspark.sql import functions as F
    flows = None
    for path in find_csvs(os.path.join(folder, day)):
        df = spark.read.csv(path, header=True)
        df = df.toDF(*[clean_name(c) for c in df.columns])
        new = "dst_ip" in df.columns
        df = df.select("timestamp", F.col("dst_ip" if new else "destination_ip").alias("to"), "flow_duration",
                       F.col("tot_fwd_pkts" if new else "total_fwd_packets").alias("sent"))
        df = date_flows(df, day, "to", "flow_duration", "sent").select("started", "start", "address", "packets", "no_duration", "no_packets")
        flows = df if flows is None else flows.unionByName(df)
    if flows is None:
        raise SystemExit(f"No CSV files for {day} under {folder}")
    return flows


def count_windows(flows):
    """One row per target and window, with all flows of that window beside it."""
    from pyspark.sql import functions as F
    counts = flows.groupBy("start", "address").agg(
        F.count("*").alias("flows"), F.sum("packets").alias("packets"), F.sum("no_duration").alias("no_duration"),
        F.sum("no_packets").alias("no_packets"), F.sum(F.col("started").isNull().cast("int")).alias("no_time")).toPandas()
    counts["all_flows"] = counts.groupby("start", dropna=False)["flows"].transform("sum")
    return counts


def windows(args):
    spark = session()
    found = count_windows(read_raw(spark, w.DAYS[args.day], args.day))
    spark.stop()
    seen = {n: int(found[n].sum()) for n in ("flows", "no_duration", "no_packets", "no_time")}
    print(f"{args.day}: {seen}, {len(found):,} targets and windows", flush=True)
    if seen["flows"] != RAW_FLOWS[args.day] or seen["no_time"] or found["address"].isna().any() or (found["address"] == "").any():
        raise SystemExit(f"Expected {RAW_FLOWS[args.day]:,} flows, all with a time and an address")
    os.makedirs(DATA, exist_ok=True)
    found.drop(columns="no_time").astype({"start": "int64"}).to_parquet(os.path.join(DATA, f"windows_{args.day}.parquet"))
    add_to(args.report, "raw_flows", args.day, seen)


def add_to(path, *keys_and_value):
    """Change one part of the report and keep the rest."""
    *keys, value = keys_and_value
    report = {}
    if os.path.exists(path):
        with open(path) as f:
            report = json.load(f)
    at = report
    for k in keys[:-1]:
        at = at.setdefault(k, {})
    at[keys[-1]] = value
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w") as f:
        json.dump(report, f, indent=1)
        f.write("\n")


def context_of(keys, counts):
    """keys: address and start of each flow. Returns the three values in the same order. Stops if a flow has no window."""
    found = keys[["start", "address"]].merge(counts[["start", "address", "flows", "packets", "all_flows"]], how="left", on=["start", "address"],
                                             validate="many_to_one")
    if len(found) != len(keys) or found["flows"].isna().any():
        raise SystemExit(f"{int(found['flows'].isna().sum())} prepared flows without a window")
    return pd.DataFrame({CONTEXT[0]: np.log1p(found["flows"]), CONTEXT[1]: np.log1p(found["packets"]),
                         CONTEXT[2]: found["flows"] / found["all_flows"]}).to_numpy("float64")


def join(args):
    """The prepared flows of a day in the order in which local_cutoff.load_day reads them, with context and the window of their end."""
    day = args.day
    path = os.path.join(FOLDERS[day], f"day={day}")
    table = pd.read_parquet(path, columns=[*FEATURES, "protocol", "destination_ip", "total_fwd_packets", "timestamp", "attack", "is_attack"])
    os.makedirs(DATA, exist_ok=True)
    keys_path = os.path.join(DATA, f"keys_{day}.parquet")
    table[["timestamp", "destination_ip", "flow_duration", "total_fwd_packets"]].assign(row=np.arange(len(table))).to_parquet(keys_path)
    spark = session()
    keys = (date_flows(spark.read.parquet(keys_path), day, "destination_ip", "flow_duration", "total_fwd_packets")
            .select("row", "start", "address").toPandas().sort_values("row").reset_index(drop=True))
    spark.stop()
    os.remove(keys_path)
    if list(keys["row"][:3]) != [0, 1, 2] or len(keys) != len(table):
        raise SystemExit("Rows lost while dating the flows")
    table[CONTEXT] = context_of(keys, pd.read_parquet(os.path.join(DATA, f"windows_{day}.parquet")))
    table["start"], table["row"] = keys["start"].to_numpy("int64"), keys["row"].to_numpy()
    table["destination_ip"] = keys["address"]
    table.drop(columns="total_fwd_packets").to_parquet(os.path.join(DATA, f"flows_{day}.parquet"))
    print(f"{day}: {len(table):,} prepared flows have their context", flush=True)


def flows_of(day):
    table = pd.read_parquet(os.path.join(DATA, f"flows_{day}.parquet"))
    table["time"] = lc.event_time(day, table["timestamp"])
    return table


def fit(train, test, name, seed, folder):
    import paper_models
    from pyspark.sql import functions as F
    print(f"{name}, seed {seed}", flush=True)
    return paper_models.run(train.orderBy(F.rand(seed)), test, SETS[name], seed, folder, only=WHICH)["results"]


def attempt(args):
    """Everything on 01-12, to find mistakes. The same flows and split as T23's same-day test, so flow only must come close to its counts."""
    from train import split_by_time
    spark = session()
    early, late = split_by_time(spark.read.parquet(os.path.join(DATA, "flows_01-12.parquet")), 0.7)
    late = late.cache()
    truth = late.select("row", "is_attack", "attack").toPandas().sort_values("row")
    for name in SETS:
        folder = os.path.join(MODELS, "try", name)
        r = fit(early, late, name, 42, folder)
        for model in WHICH:
            score = score_with(os.path.join(folder, model), late)
            counts = {"fp": int(((score > 0) & (truth["is_attack"] == 0)).sum()), "fn": int(((score <= 0) & (truth["is_attack"] == 1)).sum())}
            if counts != {k: r[model][k] for k in counts}:
                raise SystemExit(f"{name} {model}: scores give {counts}, Spark {r[model]}")
    spark.stop()
    with open(lc.T23) as f:
        old = json.load(f)["paper"]["same_day"]
    print("T23, flow only, seed 42:", {m: (old[m]["42"]["fp"], old[m]["42"]["fn"]) for m in WHICH})
    explain(flows_of("01-12"), "01-12")


def train(args):
    spark = session()
    first = spark.read.parquet(os.path.join(DATA, "flows_01-12.parquet"))
    few = first.limit(20000).cache()  # run() wants flows to test on; these are training flows and their score is no result
    for seed in final.SEEDS:
        for name in ("C", "FC"):
            fit(first, few, name, seed, os.path.join(MODELS, name, str(seed)))
    spark.stop()


def score_with(path, flows):
    """Raw score of a saved model for every flow, in the order of the rows. Above 0 is an attack at the usual cut-off."""
    from pyspark.ml import PipelineModel
    from pyspark.ml.functions import vector_to_array
    raw = vector_to_array("rawPrediction")
    found = PipelineModel.load(path).transform(flows).select("row", "prediction", (raw[1] - raw[0]).alias("score")).toPandas().sort_values("row")
    score, says = found["score"].to_numpy(), found["prediction"].to_numpy() == 1
    if not np.isfinite(score).all() or ((score > 0) != says).any():
        raise SystemExit(f"{path}: a score above 0 is not the same as Spark's answer")
    return score


def score(args):
    spark = session()
    for day in lc.FOLDERS:
        flows = spark.read.parquet(os.path.join(DATA, f"flows_{day}.parquet")).select("row", *SETS["FC"]).repartition(8).cache()
        rows = flows.count()
        os.makedirs(os.path.join(DATA, day), exist_ok=True)
        for name in ("C", "FC"):
            for seed in final.SEEDS:
                for model in WHICH:
                    found = score_with(os.path.join(MODELS, name, str(seed), model), flows)
                    if len(found) != rows:
                        raise SystemExit("Flows lost while scoring")
                    np.save(os.path.join(DATA, day, f"{model}_{name}_{seed}.npy"), found)
            print(f"  {day} {name}: scores of all seeds saved", flush=True)
        flows.unpersist()
    spark.stop()


def rules(args):
    """T18's two rules, way B, through T18's own functions. Stops unless limits and false alarms are T18's."""
    spark = session()
    day = wp.DAY
    flows = wp.read_flows(spark, w.DAYS[day]).cache()
    r = wp.facts(flows)
    begin, end = (int(r[k] // w.SECONDS * w.SECONDS) for k in ("first", "first_attack"))
    flagged, limits = wp.flag_all(wp.count_windows(flows, "B"), begin, end)
    found = flagged.select("start", "address", "flows", "packets", "attack_flows", *[f"says_{x}" for x in RULES]).toPandas()
    spark.stop()
    with open(T18) as f:
        old = json.load(f)["ways"]["B"]
    false = found[(found["start"] >= end) & (found["attack_flows"] == 0)]
    for x in RULES:
        got = (round(float(limits[x]), 3), int(false[f"says_{x}"].sum()))
        wanted = (old["limits"][x], old["false_alarms"][x]["count"])
        if got != wanted:
            raise SystemExit(f"Rule {x}: limit and false alarms {got}, but T18 had {wanted}")
    ours = pd.read_parquet(os.path.join(DATA, f"windows_{day}.parquet"))
    both = found.merge(ours, on=["start", "address"], how="outer", suffixes=("", "_here"))
    if len(both) != len(found) or len(ours) != len(found) or (both["flows"] != both["flows_here"]).any() or (both["packets"] != both["packets_here"]).any():
        raise SystemExit("The windows here are not T18's")
    found[["start", "address", *[f"says_{x}" for x in RULES]]].to_parquet(os.path.join(DATA, "rules_20-02.parquet"))
    print("Limits, false alarms and every window as in T18, way B", flush=True)


def balanced(r):
    """From the counts: all_metrics rounds to 4 digits, which could make or hide a win."""
    return (r["tp"] / (r["tp"] + r["fn"]) + r["tn"] / (r["tn"] + r["fp"])) / 2


def judge(table, flagged, attacked=None):
    """One answer per flow against the labels. table: the test flows."""
    attack, udp = table["is_attack"].to_numpy() == 1, table["protocol"].to_numpy() == 17
    r = final.count(table, flagged)
    out = {k: r[k] for k in ("tp", "fn", "fp", "tn", "recall_by_attack")}
    out["balanced_accuracy"] = balanced(r)
    if attacked is None:
        for name, part in {"http_flood": attack & ~udp, "udp_flood": attack & udp}.items():
            out[name] = {"flows": int(part.sum()), "caught": int(flagged[part].sum())}
    else:
        there = ~attack & (table["destination_ip"] == attacked).to_numpy()
        out["benign_to_attacked_address"] = {"flows": int(there.sum()), "flagged": int(flagged[there].sum())}
    return out


def together(runs):
    """runs: {seed: result of judge}. Median and range over the seeds."""
    all_of = lambda pick: lc.spread([pick(r) for r in runs.values()])
    out = {k: all_of(lambda r: r[k]) for k in ("fp", "fn", "balanced_accuracy")}
    for k, count in (("http_flood", "caught"), ("udp_flood", "caught"), ("benign_to_attacked_address", "flagged")):
        if k in next(iter(runs.values())):
            out[k] = {"flows": next(iter(runs.values()))[k]["flows"], count: all_of(lambda r: r[k][count])}
    return {**out, "seeds": {str(s): r for s, r in runs.items()}}


def answers(flow_only, both, rule_values, flow_only_ours, both_ours):
    """The three answers for one model. Lists of balanced accuracies, one per seed in the same order; rule_values: {rule: value}."""
    better_rule = max(rule_values, key=rule_values.get)
    wins = lambda other: sum(a > b for a, b in zip(both, other))
    n, change = len(both), statistics.median(both_ours) - statistics.median(flow_only_ours)
    over_f, over_rule = wins(flow_only), wins([rule_values[better_rule]] * n)
    return {"context_helps": over_f == n, "seeds_better_than_flow_only": over_f,
            "better_than_counting": over_f == n and over_rule == n, "better_counting_rule": better_rule, "seeds_better_than_that_rule": over_rule,
            "no_harm": change >= -HARM, "change_of_the_median_on_03-11": change}


def explain(table, day):
    """Medians of the context values. They explain and decide nothing."""
    kind = np.where(table["is_attack"] == 0, "benign", np.where((table["protocol"] == 17) & (day == "20-02"), "udp_flood", "attack"))
    out = {}
    for name, x in table.groupby(kind):
        out[str(name)] = {"flows": len(x), "flows_to_the_target": float(np.expm1(x[CONTEXT[0]]).median()),
                          "packets_to_the_target": float(np.expm1(x[CONTEXT[1]]).median()), "share": float(x[CONTEXT[2]].median())}
    print(f"  {day} medians of the context: {json.dumps(out)}", flush=True)
    return out


def check_flow_only(day, found, ranking):
    """F must be T26's models on T26's test flows with T26's cut-offs."""
    with open(T26) as f:
        t26 = json.load(f)
    for model in WHICH:
        for cut, theirs in (("usual", "old"), ("local", "new")):
            here = {s: (r["fp"], r["fn"]) for s, r in found[model]["F"][cut]["seeds"].items()}
            there = {str(r["seed"]): (r["fp"], r["fn"]) for r in t26["days"][day]["models"][model][theirs]["seeds"]}
            if here != there:
                raise SystemExit(f"{day} {model} {cut}: {here}, but T26 had {there}")
        if ranking[model]["F"]["seeds"] != t26["ranking"]["days"][day][model]["seeds"]:
            raise SystemExit(f"{day} {model}: the ranking is not T26's")
    print(f"  {day}: flow only gives T26's numbers", flush=True)


def evaluate_day(day, table, scores, calm_end=None):
    """scores: {model: {columns: {seed: score of every flow}}}."""
    from sklearn.metrics import roc_auc_score
    table = table.assign(attack=table["attack"].astype("category"))
    calibration, test, _ = lc.split(table, calm_end)
    tested, truth = table.iloc[test], table["is_attack"].to_numpy()[test]
    attacked = tested.loc[tested["is_attack"] == 1, "destination_ip"].value_counts().idxmax() if calm_end is None else None
    found, ranking = {}, {}
    for model, by_columns in scores.items():
        for name, by_seed in by_columns.items():
            cut = {"usual": {s: 0.0 for s in by_seed}, "local": {s: d.cutoff_for(x[calibration]) for s, x in by_seed.items()}}
            found.setdefault(model, {})[name] = {c: together({s: judge(tested, x[test] > cut[c][s], attacked) for s, x in by_seed.items()}) for c in CUTS}
            auc = {str(s): float(roc_auc_score(truth, x[test])) for s, x in by_seed.items()}
            ranking.setdefault(model, {})[name] = {**lc.spread(list(auc.values())), "seeds": auc}
    about = {"flows": len(test), "benign": int((truth == 0).sum()), "calibration_flows": len(calibration)}
    if attacked:
        about["attacked_address"] = attacked
        about["benign_flows_to_it_in_all_prepared_flows"] = int(((table["is_attack"] == 0) & (table["destination_ip"] == attacked)).sum())
    else:
        first = int(calm_end.timestamp()) // w.SECONDS * w.SECONDS
        about["calibration_flows_whose_window_ends_in_the_flood"] = int((table["start"].to_numpy()[calibration] >= first).sum())
    return {"test": about, "context_medians": explain(tested, day), "models": found, "area_under_the_curve": ranking}, test


def evaluate(args):
    with open(lc.T15) as f:
        first_attack = json.load(f)["days"]["20-02"]["first_attack_flow"]
    days = {}
    for day in lc.FOLDERS:
        table = flows_of(day)
        check = lc.load_day(day)
        if not (check["time"].equals(table["time"]) and (check["is_attack"].to_numpy() == table["is_attack"].to_numpy()).all()):
            raise SystemExit(f"{day}: the flows are not in T26's order")
        path = {"F": lambda m, s: os.path.join(lc.SCORES, day, f"{m}_{s}.npy")}
        scores = {m: {n: {s: np.load(path[n](m, s) if n in path else os.path.join(DATA, day, f"{m}_{n}_{s}.npy")) for s in final.SEEDS}
                      for n in SETS} for m in WHICH}
        days[day], test = evaluate_day(day, table, scores, pd.Timestamp(f"2018-02-20 {first_attack}") if day == "20-02" else None)
        check_flow_only(day, days[day]["models"], days[day]["area_under_the_curve"])
        if day == "20-02":
            says = pd.read_parquet(os.path.join(DATA, "rules_20-02.parquet"))
            tested = table.iloc[test]
            hit = tested[["start", "destination_ip"]].merge(says, how="left", left_on=["start", "destination_ip"], right_on=["start", "address"], validate="many_to_one")
            if len(hit) != len(tested) or hit["says_flows"].isna().any():
                raise SystemExit("A test flow without a window of the counting rules")
            days[day]["counting_rules"] = {x: judge(tested, hit[f"says_{x}"].to_numpy(bool)) for x in RULES}
    per_seed = lambda day, m, n: [r["balanced_accuracy"] for r in days[day]["models"][m][n]["usual"]["seeds"].values()]
    rule_values = {x: r["balanced_accuracy"] for x, r in days["20-02"]["counting_rules"].items()}
    verdicts = {m: answers(per_seed("20-02", m, "F"), per_seed("20-02", m, "FC"), rule_values, per_seed("03-11", m, "F"), per_seed("03-11", m, "FC"))
                for m in WHICH}
    for key, value in {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "seeds": final.SEEDS, "status": STATUS,
                       "columns": SETS, "cut_offs": {"usual": "probability 0.5, decides", "local": "T26's: at most 0.5% of the calibration flows flagged"},
                       "days": days, "answers": verdicts}.items():
        add_to(args.report, key, value)
    show(days, verdicts)
    figure(args)


def show(days, verdicts):
    for day, r in days.items():
        print(f"\n{day} {r['test']}")
        for m, by_columns in r["models"].items():
            for n, cuts in by_columns.items():
                print(f"  {m:<20} {n:<3} area {r['area_under_the_curve'][m][n]['median']:.4f}")
                for c, x in cuts.items():
                    extra = {k: x[k] for k in ("http_flood", "udp_flood", "benign_to_attacked_address") if k in x}
                    print(f"      {c:<6} false {x['fp']} missed {x['fn']} balanced {x['balanced_accuracy']} {extra}")
        for x, y in r.get("counting_rules", {}).items():
            print(f"  counting {x}: {y}")
    print(json.dumps(verdicts, indent=1))


def figure(args):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from paper_figures import GRID, INK, NAMES, SOFT
    with open(args.report) as f:
        days = json.load(f)["days"]
    colours, labels = {"F": "#8a8a8a", "C": "#f97230", "FC": "#257de0"}, {"F": "flow\nonly", "C": "context\nonly", "FC": "both"}
    fig, axes = plt.subplots(1, 2, figsize=(10.5, 4.8), layout="constrained", sharey=True)
    for ax, (day, title) in zip(axes, {"20-02": "20-02, another network (decides)", "03-11": "03-11, same network (proves little)"}.items()):
        ticks = []
        for i, m in enumerate(WHICH):
            for j, n in enumerate(SETS):
                x, r = i * 3.6 + j, days[day]["models"][m][n]["usual"]
                values, middle = [s["balanced_accuracy"] for s in r["seeds"].values()], r["balanced_accuracy"]["median"]
                ax.plot([x] * len(values), values, "o", color=colours[n], alpha=0.6, markersize=9, markeredgecolor="white")
                ax.plot([x - 0.3, x + 0.3], [middle] * 2, "-", color=colours[n], linewidth=2.5)
                ax.annotate(f"{middle:.3f}", (x, max(values)), (0, 9), textcoords="offset points", ha="center", color=INK, fontsize=10)
                ticks.append((x, labels[n]))
            ax.annotate(NAMES[m], (i * 3.6 + 1, 0), (0, -42), xycoords=("data", "axes fraction"), textcoords="offset points", ha="center", va="top", color=INK, fontsize=11)
        for x, r in days[day].get("counting_rules", {}).items():
            ax.axhline(r["balanced_accuracy"], color=INK, linewidth=1.2, linestyle="--" if x == "flows" else ":", label=f"counting {x} per target, no model: {r['balanced_accuracy']:.3f}")
        if "counting_rules" in days[day]:
            ax.legend(loc="lower right", frameon=False, fontsize=9, labelcolor=INK)
        ax.set_xticks(*zip(*ticks))
        ax.set_title(title, color=INK, fontsize=11, loc="left")
        ax.grid(axis="y", color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors=SOFT)
        ax.set_ylim(0, 1.08)
    axes[0].set_ylabel("Balanced accuracy (0.5 is guessing)", color=SOFT)
    fig.suptitle("Do the models get better when they see how much traffic a target gets? 5 seeds each, line: median", color=INK, fontsize=12, x=0.01, ha="left")
    os.makedirs(os.path.dirname(args.figure), exist_ok=True)
    fig.savefig(args.figure, dpi=200, facecolor="white")
    print(f"Saved {args.figure}")


STEPS = {"windows": windows, "join": join, "try": attempt, "train": train, "score": score, "rules": rules, "evaluate": evaluate, "figure": figure}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=STEPS)
    ap.add_argument("--day", choices=list(RAW_FLOWS), help="for windows and join")
    ap.add_argument("--report", default="docs/results/context_features.json")
    ap.add_argument("--figure", default="docs/figures/context_features.png")
    args = ap.parse_args()
    if args.step in ("windows", "join") and not args.day:
        ap.error("--day is needed for this step")
    STEPS[args.step](args)


if __name__ == "__main__":
    main()
