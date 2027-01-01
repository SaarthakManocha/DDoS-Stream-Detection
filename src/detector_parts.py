"""T30: what each part of the two-stage detector contributes, and what the window length costs. An explanation, not a new test.

Run, Kafka stopped (docker compose run --rm --no-deps spark python src/detector_parts.py ...):
     parts      on 20-02 (10 and 60 s), CIC-IDS2017 and BOUN, from the tables that src/two_stage.py saved
     count      20-02: the same tables for windows of 5, 20 and 30 seconds
     lengths    20-02: the unchanged detector with windows of 5, 10, 20, 30 and 60 seconds

The detector is the one under the tag detector-frozen-2: everything is imported from src/two_stage.py and the margin stays 0.75.
Every part's highest calm level is learned again in the same way. The unchanged detector must give its published numbers, or this stops.
"""
import argparse
import json
import os

import pandas as pd

import two_stage as t

PARTS, LENGTHS = "docs/results/detector_parts.json", "docs/results/window_lengths.json"
# own = False: b is 0 everywhere, in stage 2 too. network = False: c is 1. stage_2 = False: every flow of an alerted target is flagged.
VARIANTS = {"full": {}, "flows_only": {"signals": ["F"]}, "packets_only": {"signals": ["P"]}, "with_sources": {"signals": ["F", "P", "S"]},
            "without_b": {"own": False}, "without_c": {"network": False}, "without_stage_2": {"stage_2": False}}
DATA = ("20-02", "20-02_60s", "ids2017", *t.BOUN_FILES)
SECONDS = (5, 10, 20, 30, 60)
NAME = {s: {10: "20-02", 60: "20-02_60s"}.get(s, f"20-02_{s}s") for s in SECONDS}
NEW = [s for s in SECONDS if NAME[s] not in t.SETUP]
t.SETUP.update({NAME[s]: {**t.SETUP["20-02"], "seconds": s} for s in NEW})


def learn(targets, calm, seconds, own=True, network=True):
    """t.Learned, with b = 0 or c = 1 put in before the highest calm level is taken."""
    learned = t.Learned(targets, calm, seconds)
    for levels in (learned.early_levels, learned.levels):
        if not own:
            levels.own = levels.own * 0.0
        if not network:
            levels.network = dict.fromkeys(t.SIGNALS, 1.0)
    late = t.part(targets, learned.middle, calm[1])
    learned.highest = {x: float(learned.early_levels.relative(late, x).max()) for x in t.SIGNALS}
    return learned


def run(name, setting, tables, flows=None, signals=None, own=True, network=True, stage_2=True):
    """One variant on one data set. Returns its result and the alerts as rows."""
    targets, attacks, periods, sources = tables
    setting = {**setting, "signals": signals or setting["signals"]}
    judge, learned = t.Judge(name, attacks, periods), learn(targets, periods["calm"], t.SETUP[name]["seconds"], own, network)
    relative = t.relatives(targets, learned)
    alert = t.alerts(targets, relative, learned, setting) & judge.in_test(targets["start"])
    found = targets[alert]
    out = t.clean(judge.by_window(found["start"].to_numpy(), found["address"].to_numpy()))
    victim = learned.levels
    out["limits"] = {x: learned.limits(setting["margin"])[x] for x in setting["signals"]}
    # The smallest count of one window that gives an alert at the victim.
    out["needed_at_the_victim"] = {x: float(2 ** limit * (victim.usual([judge.victim], x)[0] + victim.network[x]) - victim.network[x])
                                   for x, limit in out["limits"].items()}
    marked, happened = t.second_stage(targets, relative, alert, learned, setting, sources) if alert.any() else (found[:0].assign(source=""), None)
    out["alerts_with_too_many_sources"] = 0 if happened is None else int((happened["needed"] > t.MOST_SOURCES).sum())
    if flows is not None:
        flagged = t.member(flows, marked, ["start", "address", "source"]) if stage_2 else t.member(flows, found, ["start", "address"])
        out["flows"] = t.clean(judge.by_flow(flows, flagged))
    return out, found


def tables(name):
    return (*t.load(name), pd.read_parquet(os.path.join(t.DATA, name, "sources")))


def flows_of(name):
    """The flows that the published report judged. BOUN has none."""
    if name.startswith("20-02"):
        return t.flows_2018(t.SETUP[name]["seconds"])[0]
    if name == "ids2017":
        flows = pd.read_parquet(os.path.join(t.DATA, name, "flows"), columns=["row", "start", "address", "source", "attack"]).sort_values("row")
        return flows[flows["attack"] != t.NOT_A_FLOOD].reset_index(drop=True)


def published():
    out = {}
    for path in (t.DEVELOPMENT, t.TEST):
        with open(path) as f:
            out.update({name: d["methods"]["two_stage"] for name, d in json.load(f)["data"].items()})
    return out


def differs(result, old):
    """What the unchanged detector gives that its published report does not say."""
    keys = [k for k in ("attacks", "floods", "false_alarms", "false_alarms_per_hour", "flows") if k in result]
    return [k for k in keys if json.loads(json.dumps(result[k])) != old[k]]


def same_as_published(name, result, old):
    wrong = differs(result, old[name])
    if wrong:
        raise SystemExit(f"{name}: the unchanged detector does not give its published {wrong}")


def line(name, variant, r):
    text = " ".join(f"{a} {x['caught']}/{x['windows']}" for a, x in r["attacks"].items())
    flows = r.get("flows")
    print(f"{name:<10} {variant:<16} floods {r['floods']['caught']}/{r['floods']['windows']} ({text}) false {r['false_alarms']:,}" + (
        f" | missed {flows['fn']:,} false {flows['fp']:,} victim {flows['benign_to_the_victim']['flagged']} balanced {flows['balanced_accuracy']:.4f}" if flows else "")
        + f" | needs {({k: round(v) for k, v in r['needed_at_the_victim'].items()})}", flush=True)


def parts(args):
    setting, old, out = t.chosen()["setting"], published(), {}
    for name in DATA:
        data, flows, out[name] = tables(name), flows_of(name), {}
        for variant, change in VARIANTS.items():
            out[name][variant], _ = run(name, setting, data, flows, **change)
            line(name, variant, out[name][variant])
            if variant == "full":
                same_as_published(name, out[name][variant], old)
    t.save(PARTS, {"status": "explanation after the test, not a new test; the detector and its verdicts do not change", "setting": setting,
                   "variants": VARIANTS, "data": out})


def count(args):
    from pyspark.sql import functions as F
    spark = t.session()
    flows = t.read_2018(spark).cache()
    t.readable(flows, 7_948_748, "20-02")
    first, last, attack = flows.agg(F.min("started"), F.max("time"), F.min(F.when(F.col("attack") != "benign", F.col("started")))).first()
    for s in NEW:
        folder, down = os.path.join(t.DATA, NAME[s]), lambda x: int(x // s * s)
        t.save_counts(flows, s, folder)
        t.save_periods(folder, calm=[down(first), down(attack)], test=[[down(attack), down(last) + s]])
        print(f"Counted windows of {s} seconds", flush=True)
    spark.stop()


def lengths(args):
    setting, old, out = t.chosen()["setting"], published(), {}
    for s in SECONDS:
        out[s], _ = run(NAME[s], setting, tables(NAME[s]))
        line(NAME[s], f"{s} seconds", out[s])
        if s not in NEW:
            same_as_published(NAME[s], out[s], old)
    t.save(LENGTHS, {"status": "explanation on the development day 20-02, same margin; no setting is chosen from it", "setting": setting, "seconds": out})


if __name__ == "__main__":
    steps = {"parts": parts, "count": count, "lengths": lengths}
    ap = argparse.ArgumentParser()
    ap.add_argument("step", choices=list(steps))
    args = ap.parse_args()
    steps[args.step](args)
