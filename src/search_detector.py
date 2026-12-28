"""T23, step 1: choose a better detector on 01-12 alone. 03-11 is not opened here.

Run: docker compose run --rm --no-deps spark python src/search_detector.py --time    a few fits, prints seconds and no scores
     docker compose run --rm --no-deps spark python src/search_detector.py           everything, then the table and the winner

The danger is an attack that was not in training, so the check copies that: the 12 attack types in alphabetical order are dealt out to 4
folds. A fold trains on the other 9 types and is tested on its own 3. By time, for every type and for benign (same cut as train.split_by_time):
  first 70%   training. Of the benign flows, the last tenth of this part is held back and only sets the cut-off "0.5% false alarms".
              Each fit serves both cut-offs, so the models judged at 0.5 were trained without that tenth too.
  last 30%    test
Of each part and type a 20% sample is used (seed 42), of WebDDoS everything. In the sample about 800 benign flows set the cut-off, so 4 of them.
Score: balanced accuracy of one left-out type against the benign test flows, mean over the 12 types, then over 2 seeds. A seed also shuffles
the training rows. Highest score wins; if equal, the better worst type, then the earlier one in the list.
The two combinations use the best Logistic Regression and the best XGBoost of this search, whatever features and cut-off those have.
Fits are kept in data/detector_search, so an interrupted run goes on where it stopped. Every fit uses one thread; 8 run side by side.
"""
import argparse
import csv
import datetime
import json
import os
import shutil
import sys
import tempfile
import time

for name in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS"):
    os.environ[name] = "1"  # before numpy is loaded

import numpy as np
import pandas as pd

from detector import (BOTH, CUTOFFS, FAMILIES, LR, MEAN, PORT, XGB, add_port_groups, combine, cutoff_for, feature_sets, fit, middle,
                      usable_columns)

FOLDS, SEEDS, SHARE, TRAIN_SHARE, HELD_BACK = 4, (42, 43), 0.2, 0.7, 0.1
WHOLE = "webddos"
TRAINING, CUTOFF, TEST = 0, 1, 2


def deal(types):
    """{type: fold}, in alphabetical order, one by one."""
    return {t: i % FOLDS for i, t in enumerate(sorted(types))}


def parts(table):
    """Which part of its own type each flow belongs to. Equal times get equal ranks, so a tie is never on both sides."""
    time_of = pd.to_datetime(table["timestamp"])
    if time_of.isna().any():
        raise SystemExit("Some rows have an unreadable timestamp")
    groups = time_of.groupby(table["attack"])
    rank = (groups.rank(method="min") - 1) / (groups.transform("size") - 1)
    part = np.where(rank < TRAIN_SHARE, TRAINING, TEST)
    held = (table["is_attack"] == 0) & (rank >= TRAIN_SHARE * (1 - HELD_BACK)) & (rank < TRAIN_SHARE)
    return np.where(held, CUTOFF, part)


def sample(table, part, seed):
    """Row numbers of the sample, in time order as in the file."""
    random, chosen = np.random.default_rng(seed), []
    for (attack, _), rows in sorted(pd.Series(np.arange(len(table))).groupby([table["attack"].to_numpy(), part])):
        n = len(rows) if attack == WHOLE else round(SHARE * len(rows))
        chosen.append(random.choice(rows.to_numpy(), n, replace=False))
    return np.sort(np.concatenate(chosen))


def prepare(data, folder, seed):
    table = pd.read_parquet(data)
    sets = feature_sets(usable_columns(table))
    add_port_groups(table)
    columns = sorted(set().union(*sets.values()))
    part = parts(table)
    rows = sample(table, part, seed)
    np.save(os.path.join(folder, "x.npy"), table[columns].to_numpy("float64")[rows])
    types = table["attack"].to_numpy()[rows]
    fold = pd.Series(types).map(deal(set(types) - {"benign"})).fillna(-1).to_numpy("int64")
    np.savez(os.path.join(folder, "rows.npz"), part=part[rows], fold=fold, attack=types.astype(str))
    counts = pd.DataFrame({"attack": types, "part": part[rows]}).groupby(["attack", "part"]).size().unstack(fill_value=0)
    return {"feature_sets": sets, "columns": columns, "folds": deal(set(types) - {"benign"}),
            "rows": {a: {n: int(r.get(k, 0)) for k, n in ((TRAINING, "training"), (CUTOFF, "cut_off"), (TEST, "test"))}
                     for a, r in counts.iterrows()}}


def fold_rows(rows, fold):
    """Row numbers for training, for the cut-off and for the test of one fold."""
    benign, part = rows["fold"] == -1, rows["part"]
    return (np.flatnonzero((part == TRAINING) & (rows["fold"] != fold)), np.flatnonzero(part == CUTOFF),
            np.flatnonzero((part == TEST) & (benign | (rows["fold"] == fold))))


def key(setting):
    return ", ".join(f"{k} {v}" for k, v in setting.items())


def work(job):
    """All settings of one family on one feature set, fold and seed. Saves scores; judges nothing."""
    folder, out, columns, all_columns, name, family, fold, seed = job
    x = np.load(os.path.join(folder, "x.npy"), mmap_mode="r")
    rows = dict(np.load(os.path.join(folder, "rows.npz")))
    training, cutoff, test = fold_rows(rows, fold)
    training = np.random.default_rng(seed).permutation(training)
    at = [all_columns.index(c) for c in columns]
    train_x, cut_x, test_x = [np.asarray(x[r][:, at]) for r in (training, cutoff, test)]
    y, scores, notes = (rows["fold"][training] != -1).astype("int64"), {}, []
    for setting in FAMILIES[family]:
        shorter = None
        if family == XGB:  # the first 100 of 300 trees are the model with 100 trees, so one fit serves both
            if setting["trees"] == 100:
                continue
            shorter = {**setting, "trees": 100}
        start = time.perf_counter()
        model = fit(family, setting, columns, train_x, y, seed, threads=1)
        notes.append({"features": name, "model": family, "setting": key(setting), "fold": fold + 1, "seed": seed,
                      "seconds": round(time.perf_counter() - start, 2), **model.notes})
        scores[key(setting)] = np.concatenate([model.score(cut_x), model.score(test_x)])
        if shorter:
            scores[key(shorter)] = np.concatenate([model.score(cut_x, 100), model.score(test_x, 100)])
    with open(out + ".part", "wb") as f:
        np.savez(f, notes=json.dumps(notes), **scores)
    os.replace(out + ".part", out)
    return notes


def judge(cut_scores, test_scores, attack, cutoff, half):
    """Balanced accuracy of each left-out type, at the cut-off with this name."""
    limit = half if cutoff == CUTOFFS[0] else cutoff_for(cut_scores)
    flagged = test_scores > limit
    alarms = flagged[attack == "benign"].mean()
    return {t: (flagged[attack == t].mean() + 1 - alarms) / 2 for t in np.unique(attack) if t != "benign"}, alarms


def summary(name, family, setting, cutoff, found, order):
    """found: {seed: [(result of judge) per fold]}"""
    per_seed = {s: {t: v for types, _ in folds for t, v in types.items()} for s, folds in found.items()}
    types = {t: float(np.mean([v[t] for v in per_seed.values()])) for t in sorted(next(iter(per_seed.values())))}
    worst = min(types, key=types.get)
    return {"features": name, "model": family, "setting": setting, "cut_off": cutoff,
            "score": float(np.mean([np.mean(list(v.values())) for v in per_seed.values()])), "worst": types[worst], "worst_type": worst,
            "without_webddos": float(np.mean([v for t, v in types.items() if t != WHOLE])), "webddos": types.get(WHOLE),
            "false_alarm_rate": float(np.mean([a for folds in found.values() for _, a in folds])),
            **{f"seed_{s}": float(np.mean(list(v.values()))) for s, v in per_seed.items()}, "types": types, "order": order}


def rank(candidates):
    return sorted(candidates, key=lambda c: (-c["score"], -c["worst"], c["order"]))


def tables(folder, out, seeds):
    rows = dict(np.load(os.path.join(folder, "rows.npz")))
    split = [fold_rows(rows, f) for f in range(FOLDS)]
    attack, n = [rows["attack"][s[2]] for s in split], [len(s[1]) for s in split]
    names = ["F1", "F2", "F3", "F4", "F5"]
    stored = {(f, m, k, s): dict(np.load(os.path.join(out, f"{f}-{m}-{k + 1}-{s}.npz")))
              for f in names for m in FAMILIES for k in range(FOLDS) for s in seeds}
    candidates = []

    def add(name, family, setting, get):
        for cutoff in CUTOFFS:
            found = {s: [judge(get(k, s)[:n[k]], get(k, s)[n[k]:], attack[k], cutoff, middle(family)) for k in range(FOLDS)] for s in seeds}
            candidates.append(summary(name, family, setting, cutoff, found, len(candidates)))

    for name in names:
        for family, settings in FAMILIES.items():
            for setting in settings:
                add(name, family, key(setting), lambda k, s: stored[name, family, k, s][key(setting)])
    best = {m: next(c for c in rank(candidates) if c["model"] == m) for m in (LR, XGB)}
    a, b = best[LR], best[XGB]
    for kind in (MEAN, BOTH):
        add(f"{a['features']} and {b['features']}", kind, f"{a['setting']} | {b['setting']}",
            lambda k, s: combine(kind, *[stored[c["features"], c["model"], k, s][c["setting"]] for c in (a, b)]))
    notes = [note for held in stored.values() for note in json.loads(str(held["notes"]))]
    return rank(candidates), best, notes


def settled(notes):
    """How many Logistic Regression fits settled, for each setting."""
    count = {}
    for note in notes:
        if note["model"] == LR:
            entry = count.setdefault(f"{note['features']}, {note['setting']}", {"fits": 0, "settled": 0, "second_method": 0})
            entry["fits"] += 1
            entry["settled"] += note["settled"]
            entry["second_method"] += note["second_method"]
    return count


def write_table(path, ranked):
    types = sorted(ranked[0]["types"])
    with open(path, "w", newline="") as f:
        out = csv.writer(f, lineterminator="\n")
        out.writerow(["rank", "features", "model", "setting", "cut_off", "score", "worst", "worst_type", "without_webddos", "webddos",
                      "false_alarm_rate", *[k for k in ranked[0] if k.startswith("seed_")], *[f"type_{t}" for t in types]])
        for i, c in enumerate(ranked, 1):
            numbers = [c["without_webddos"], c["webddos"], c["false_alarm_rate"], *[v for k, v in c.items() if k.startswith("seed_")],
                       *[c["types"][t] for t in types]]
            out.writerow([i, c["features"], c["model"], c["setting"], c["cut_off"], f"{c['score']:.6f}", f"{c['worst']:.6f}", c["worst_type"],
                          *["" if v is None else f"{v:.6f}" for v in numbers]])


def main():
    from joblib import Parallel, delayed
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/processed/day=01-12")
    ap.add_argument("--out", default="data/detector_search")
    ap.add_argument("--report", default="docs/results/detector_search.json")
    ap.add_argument("--table", default="docs/results/detector_search.csv")
    ap.add_argument("--jobs", type=int, default=8)
    ap.add_argument("--time", action="store_true", help="fit fold 1, seed 42, features F1 and F4 only; print seconds, no scores")
    args = ap.parse_args()
    if "03-11" in args.data:
        raise SystemExit("03-11 must not be used to choose anything")

    os.makedirs(args.out, exist_ok=True)
    folder = tempfile.mkdtemp()  # the container's own disk is faster than the project folder
    about = prepare(args.data, folder, 42)
    print("Rows", json.dumps(about["rows"]), "\nUsable columns", len(about["feature_sets"]["F4"]), flush=True)
    jobs = [(folder, os.path.join(args.out, f"{name}-{family}-{fold + 1}-{seed}.npz"), about["feature_sets"][name], about["columns"], name,
             family, fold, seed)
            for seed in SEEDS for fold in range(FOLDS) for family in (LR, XGB, "random_forest") for name in ("F4", "F5", "F3", "F1", "F2")]
    if args.time:
        jobs = [j for j in jobs if j[4] in ("F1", "F4") and j[6] == 0 and j[7] == 42]
    waiting = [j for j in jobs if not os.path.exists(j[1])]
    start = time.monotonic()
    for i, notes in enumerate(Parallel(n_jobs=args.jobs, return_as="generator_unordered")(delayed(work)(j) for j in waiting), 1):
        first = notes[0]
        print(f"{time.monotonic() - start:7.0f} s | {i}/{len(waiting)} | {first['features']} {first['model']} fold {first['fold']} seed {first['seed']} | "
              + (" ".join(f"[{n['setting']}: {n['seconds']} s{'' if n.get('settled', True) else ', NOT settled'}"
                          f"{', ' + str(n['newton_steps']) + ' Newton steps' if 'newton_steps' in n else ''}]" for n in notes) if args.time
                 else f"{sum(n['seconds'] for n in notes):.0f} s"), flush=True)
    if args.time:
        return shutil.rmtree(folder)

    ranked, best, notes = tables(folder, args.out, SEEDS)
    shutil.rmtree(folder)
    write_table(args.table, ranked)
    short = lambda c: {k: v for k, v in c.items() if k != "order"}
    first_without = max(ranked, key=lambda c: c["without_webddos"])
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "sample_seed": 42, "seeds": SEEDS,
              "chosen_on": "01-12 only, but the ideas were formed by people who had seen 03-11", "candidates": len(ranked), "table": args.table,
              "rows_in_sample": about["rows"], "folds": {t: f + 1 for t, f in about["folds"].items()}, "feature_sets": about["feature_sets"],
              "winner": short(ranked[0]), "best_logistic_regression": short(best[LR]), "best_xgboost": short(best[XGB]),
              "best_without_webddos": short(first_without), "logistic_regression_settled": settled(notes),
              "fitting_seconds": round(sum(n["seconds"] for n in notes)), "wall_seconds_of_this_run": round(time.monotonic() - start)}
    with open(args.report, "w") as f:
        json.dump(report, f, indent=1)
        f.write("\n")
    for i, c in enumerate(ranked[:12], 1):
        print(f"{i:>3} {c['score']:.5f} worst {c['worst']:.4f} {c['worst_type']:<8} | {c['features']} {c['model']} {c['setting']} | {c['cut_off']}")
    print(f"Saved {args.report} and {args.table}")


if __name__ == "__main__":
    main()
