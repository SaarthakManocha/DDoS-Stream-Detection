"""T21, step 3: risk levels and the simulated response on a live replay, compared with the same rules run offline.

Run on Windows, after src/train_types.py and src/risk_levels.py. Standard library only:
  docker compose up -d --wait kafka
  python src/response_test.py

20,000 flows of 03-11 (seed 42, in time order, IDs from T20) go through Kafka at 200 a second. src/stream_score.py scores them and applies
src/respond.py on the clock of their sending. Offline, the same rules get the batch scores in the same order and with the same sending times;
class, risk and action must be equal. What would have been stopped is given twice: as if every decision were immediate, and with
the real delay, where flows sent before the decision existed get through. Nothing is blocked in either case.
"""
import argparse
import datetime
import json
import os
import sys
import uuid

from respond import PROTECTED, Response, by_type, summary
from stream_vs_batch import stream

SAME = ("class", "risk", "action", "stopped_by", "because_of", "starts", "why")


def read(path):
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f]


def offline(live, scores, cutoff, protected=PROTECTED):
    """The rules on the batch scores. Only order and sending times come from the live run."""
    engine, rows = Response(cutoff, protected), []
    for r in live:
        s = scores[r["flow"]]
        rows.append({"flow": r["flow"], "source": s["source_ip"], "is_attack": s["is_attack"], "attack": s["attack"], "type": s["type"],
                     "sent": r["sent"], **engine.decide(r["flow"], s["source_ip"], r["sent"], s["attack_probability"], s["type_probability"])})
    return rows


def time_to_block(rows, scored):
    """Per source with attack flows: from its first attack flow to the first block after it, by the rule alone and until the decision existed."""
    first, out = {}, {}
    for i, r in enumerate(rows):
        if r["is_attack"]:
            first.setdefault(r["source"], i)
    for source, i in first.items():
        own = [r for r in rows[i:] if r["source"] == source]
        block = next((n for n, r in enumerate(own) if r["starts"] == "block"), None)
        if block is None:
            out[source] = {"blocked": False, "protected": own[0]["protected"], "attack_flows": sum(r["is_attack"] for r in own)}
            continue
        known_at = scored[own[block]["flow"]]
        out[source] = {"blocked": True, "because": own[block]["why"], "attack_flows": sum(r["is_attack"] for r in own),
                       "rule_alone": {"seconds": round(own[block]["sent"] - own[0]["sent"], 3), "flows": block + 1},
                       "with_delay": {"seconds": round(known_at - own[0]["sent"], 3), "flows": sum(r["sent"] <= known_at for r in own)}}
    return out


def responses(rows):
    """Every block and limit that was set off: how many, by what, and on how many sources without any attack flow."""
    bad = {r["source"] for r in rows if r["is_attack"]}
    out = {}
    for r in rows:
        if r["starts"]:
            k = out.setdefault(f"{r['starts']}: {r['why']}", {"times": 0, "sources": set(), "sources_without_attack_flows": set()})
            k["times"] += 1
            k["sources"].add(r["source"])
            if r["source"] not in bad:
                k["sources_without_attack_flows"].add(r["source"])
    return {k: {a: len(b) if isinstance(b, set) else b for a, b in v.items()} for k, v in sorted(out.items())}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="data/with_without", help="holds sample/, the 20,000 flows with IDs")
    ap.add_argument("--models", default="data/models/paper/unseen_day")
    ap.add_argument("--response", default="data/models/response")
    ap.add_argument("--scores", default="data/response/sample_scores.jsonl")
    ap.add_argument("--rows", type=int, default=20000)
    ap.add_argument("--rate", type=float, default=200)
    ap.add_argument("--report", default="docs/results/response_live.json")
    args = ap.parse_args()
    folder = f"data/response/t21-{uuid.uuid4().hex[:6]}"
    os.makedirs(folder)
    log = f"{folder}/responses.jsonl"
    counts, book = stream("random_forest", args, folder, ("--response", args.response, "--response-log", log))
    live = sorted(read(log), key=lambda r: r["offset"])
    scores = {s["replay_id"]: s for s in read(args.scores)}
    with open(f"{args.response}/types.json", encoding="utf-8") as f:
        cutoff = json.load(f)["cutoff"]
    if len(live) != args.rows or {r["flow"] for r in live} != set(scores):
        raise SystemExit(f"FAIL {len(live)} responses for {len(scores)} flows")

    again = offline(live, scores, cutoff)
    different = {k: sum(a[k] != b[k] for a, b in zip(live, again)) for k in SAME}
    scored = {r["flow"]: r["scored"] for r in live}
    open_network = offline(live, scores, cutoff, protected=())
    waits = sorted(r["scored"] - r["sent"] for r in live)
    report = {"command": "python " + " ".join(sys.argv), "date": datetime.date.today().isoformat(), "sample_seed": 42, "log": folder,
              "flows_per_second": args.rate, "cutoff": cutoff, **counts, "live_and_offline_differ": different,
              "largest_probability_difference": max(abs(r[k] - scores[r["flow"]][k]) for r in live for k in ("attack_probability", "type_probability")),
              "ledger_flagged": sum(p == 1 for _, _, _, p, _ in book), "delay_seconds": {"median": round(waits[len(waits) // 2], 3), "largest": round(waits[-1], 3)},
              "by_type": by_type(live), "time_to_block": time_to_block(live, scored), "responses": responses(live),
              "decision_immediate": summary(live), "with_real_delay": summary(live, scored)["stopped"],
              "without_protected_network": {"decision_immediate": summary(open_network)["stopped"], "with_real_delay": summary(open_network, scored)["stopped"],
                                            "responses": responses(open_network)}}
    with open(args.report, "w", encoding="utf-8", newline="\n") as f:
        json.dump(report, f, indent=1)
        f.write("\n")
    print(json.dumps(report, indent=1))
    if any(different.values()):
        raise SystemExit("FAIL live and offline differ; find the cause before reporting")


if __name__ == "__main__":
    main()
