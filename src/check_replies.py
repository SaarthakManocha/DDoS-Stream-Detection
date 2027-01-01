"""T30: what are the false alarms of the test on CIC-IDS2017? Found after the test, an explanation and not a correction.

Run: docker compose run --rm --no-deps spark python src/check_replies.py

A reviewer saw that most alerts for 172.16.0.1, the translated address of the attackers, fall in the Friday flood, and that the flows behind them are
the web server answering that flood, labelled BENIGN. This checks it in the raw Friday file, with its own reading of the times.
A server answers to the port that the client used. But a flood uses so many ports that a match anywhere in the file could be chance,
so the match is also counted within the same or the minute before, next to the share of all ports that would match by chance.
"""
import os

import pandas as pd

import detector_parts as p
import two_stage as t

REPORT = "docs/results/replies_to_the_flood.json"
SERVER, ATTACKER, WEB = "192.168.10.50", "172.16.0.1", 80
FRIDAY = "Friday-WorkingHours-Afternoon-DDos.pcap_ISCX.csv"
PORTS = range(1024, 65536)  # a client's own port lies here


def read(path):
    flows = pd.read_csv(path, encoding="latin-1", skipinitialspace=True, low_memory=False,
                        usecols=lambda c: c.strip() in ("Source IP", "Source Port", "Destination IP", "Destination Port", "Timestamp", "Label"))
    flows.columns = ["source", "source_port", "address", "port", "time", "label"]
    time = pd.to_datetime(flows["time"], format="%d/%m/%Y %H:%M")
    time += pd.to_timedelta(time.dt.hour.between(1, 7) * 12, unit="h")
    flows["start"] = (time - pd.Timestamp(0)) // pd.Timedelta(seconds=1)
    return flows


def replies(flows, windows=None):
    """Flows from the web server's port 80 to the attacker, in the given minutes or all of them."""
    answers = flows[(flows["source"] == SERVER) & (flows["source_port"] == WEB) & (flows["address"] == ATTACKER)]
    flood = flows[(flows["source"] == ATTACKER) & (flows["address"] == SERVER) & (flows["label"] == "DDoS")]
    if windows is not None:
        answers = answers[answers["start"].isin(windows)]
    benign = answers[answers["label"] == "BENIGN"]
    used = set(flood["source_port"])
    by_minute = flood.groupby("start")["source_port"].agg(set)
    nearby = {m: len((by_minute.get(m, set()) | by_minute.get(m - 60, set())) & set(PORTS)) / len(PORTS) for m in answers["start"].unique()}
    recent = set(zip(flood["start"], flood["source_port"])) | set(zip(flood["start"] + 60, flood["source_port"]))
    return {"flows": len(answers), "labelled_benign": len(benign), "to_a_port_of_a_ddos_flow": int(answers["port"].isin(used).sum()),
            "to_a_port_of_a_ddos_flow_of_the_same_or_the_minute_before": sum(x in recent for x in zip(answers["start"], answers["port"])),
            "share_of_all_client_ports_used_then": float(answers["start"].map(nearby).mean()), "different_ports": int(answers["port"].nunique()), "share_of_all_client_ports_used_by_ddos_flows": len(used & set(PORTS)) / len(PORTS)}


def main():
    setting, data = t.chosen()["setting"], p.tables("ids2017")
    targets, attacks, periods, _ = data
    ours, found = p.run("ids2017", setting, data)
    p.same_as_published("ids2017", ours, p.published())
    judge = t.Judge("ids2017", attacks, periods)
    flags, _ = t.counting(targets, periods["calm"], judge.seconds, "flows")
    counting = targets[flags & judge.in_test(targets["start"])]
    flows, out = read(os.path.join(t.IDS2017, FRIDAY)), {}
    ddos = flows.loc[flows["label"] == "DDoS", "start"]
    wrong = {}
    for method, alerts in (("two_stage", found), ("counting_flows", counting)):
        false = alerts[~((alerts["address"] == judge.victim) & alerts["start"].isin(judge.right))]
        to_attacker = false[(false["address"] == ATTACKER) & false["start"].between(ddos.min(), ddos.max())]
        wrong[method] = set(to_attacker["start"])
        out[method] = {"false_alarms": len(false), "for_the_attacker_during_the_friday_flood": len(to_attacker), "others": len(false) - len(to_attacker),
                       "other_alerts": [[pd.Timestamp(s, unit="s").strftime("%d %b %H:%M"), a, int(n)] for s, a, n in
                                        false.drop(to_attacker.index)[["start", "address", "flows"]].itertuples(index=False)]}
    windows = wrong["two_stage"]
    there = targets[(targets["address"] == ATTACKER) & targets["start"].isin(windows)]
    out["same_windows_for_both_methods"] = windows == wrong["counting_flows"]
    out["all_flows_to_the_attacker_in_these_windows"] = int(there["flows"].sum())
    out["answers_in_the_whole_file"], out["answers_in_these_windows"] = replies(flows), replies(flows, windows)
    floods = data[1][(attacks["address"] == judge.victim) & attacks["attack"].isin(judge.floods)]
    missed = ~floods["start"].isin(set(found.loc[found["address"] == judge.victim, "start"]))
    out["missed_flood_windows"] = {"windows": int(floods.loc[missed, "start"].nunique()), "attack_flows": int(floods.loc[missed, "flows"].sum()),
                                   "all_flood_flows": int(floods["flows"].sum()), "share": float(floods.loc[missed, "flows"].sum() / floods["flows"].sum())}
    t.save(REPORT, {"status": "found after the test, an explanation; the published numbers stay 21 and 26", **out})
    print(pd.Series(out).to_json(indent=1))


if __name__ == "__main__":
    main()
