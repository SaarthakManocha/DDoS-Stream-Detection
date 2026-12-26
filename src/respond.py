"""T21: class, risk and simulated response for each flow. One set of rules for the batch and the live stream.

Not run by itself. Plain Python, no Spark. Nothing is blocked: this only counts what would have been stopped.

  class     normal   attack probability under 0.5
            known    0.5 or more, and the type model is sure enough of one of the attack types it was trained on
            unknown  0.5 or more, and its highest type probability is below the cut-off
  risk      none     attack probability under 0.3                              allow
            low      0.3 to under 0.5                                          allow and watch
            medium   known, fewer than 10 flagged flows from this source in 10 s    log, and limit the source for 60 s
            high     unknown, or 10 or more flagged flows from this source in 10 s  block the source for 60 s
Details the plan left open: the 10 includes the flow being judged. That flow itself passes, because it has ended when it is
scored. A block or limit is not extended; after it ends, the next medium or high flow starts a new one. A block replaces a limit,
never the other way round. The detector still sees flows that would have been stopped. Protected sources are never limited or blocked.
"""
import ipaddress
from collections import deque

FLAGGED, WATCHED = 0.5, 0.3
MANY, WINDOW, LASTS, ONE_IN = 10, 10.0, 60.0, 10  # flagged flows, seconds they count, seconds a response lasts, share let through
PROTECTED = ("192.168.50.0/24",)  # the victim's own network
CLASSES, RISKS = ("normal", "known", "unknown"), ("none", "low", "medium", "high")


class Response:
    """Keeps what each source did lately. The state is in memory only: a restarted scorer begins without it."""

    def __init__(self, cutoff, protected=PROTECTED):
        self.cutoff, self.networks = cutoff, [ipaddress.ip_network(n) for n in protected]
        self.recent, self.active, self.known_protected = {}, {}, {}

    def is_protected(self, source):
        if source not in self.known_protected:
            address = ipaddress.ip_address(source)
            self.known_protected[source] = any(address in n for n in self.networks)
        return self.known_protected[source]

    def decide(self, flow, source, at, attack, type_probability):
        """at: seconds on any clock that does not run backwards. Returns what happens to this flow and what it sets off."""
        out = {"stopped_by": None, "because_of": None, "starts": None, "why": None}
        measure = self.active.get(source)
        if measure and at >= measure["until"]:
            del self.active[source]
            measure = None
        if measure:  # set off by an earlier flow of the same source
            measure["seen"] += 1
            if measure["kind"] == "block" or measure["seen"] % ONE_IN:
                out.update(stopped_by=measure["kind"], because_of=measure["flow"])

        flagged = attack >= FLAGGED
        many = False
        if flagged:
            times = self.recent.setdefault(source, deque())
            times.append(at)
            while times[0] <= at - WINDOW:
                times.popleft()
            many = len(times) >= MANY
        kind = "normal" if not flagged else "unknown" if type_probability < self.cutoff else "known"
        risk = ("high" if many or kind == "unknown" else "medium") if flagged else "low" if attack >= WATCHED else "none"
        out.update({"class": kind, "risk": risk, "protected": self.is_protected(source)})
        out["action"] = {"none": "allow", "low": "allow and watch", "medium": "log and rate-limit", "high": "block"}[risk]
        if flagged and out["protected"]:
            out["action"] = "log only, protected"
        elif risk == "high" and not (measure and measure["kind"] == "block"):
            self.start(source, "block", flow, at, out, "unknown" if kind == "unknown" else "10 flagged")
        elif risk == "medium" and not measure:
            self.start(source, "limit", flow, at, out, "known")
        return out

    def start(self, source, kind, flow, at, out, why):
        self.active[source] = {"kind": kind, "flow": flow, "until": at + LASTS, "seen": 0}
        out.update(starts=kind, why=why)


def share(part, whole):
    return round(part / whole, 6) if whole else None


def by_type(rows):
    """Per true type: classes, risk levels, and the names given to flows that count as known."""
    out = {}
    for r in rows:
        t = out.setdefault(r["attack"], {"flows": 0, "classes": dict.fromkeys(CLASSES, 0), "risks": dict.fromkeys(RISKS, 0),
                                        "named_as": {}})
        t["flows"] += 1
        t["classes"][r["class"]] += 1
        t["risks"][r["risk"]] += 1
        if r["class"] == "known":
            t["named_as"][r["type"]] = t["named_as"].get(r["type"], 0) + 1
    for t in out.values():
        flagged = t["flows"] - t["classes"]["normal"]
        t["unknown_share_of_flagged"] = round(t["classes"]["unknown"] / flagged, 4) if flagged else None
        t["named_as"] = dict(sorted(t["named_as"].items(), key=lambda x: -x[1]))
    return dict(sorted(out.items()))


def summary(rows, scored=None):
    """rows: dicts with flow, source, is_attack and what decide() returned. scored: {flow: when its decision existed}, with each
    row's sent time. Then a flow counts as stopped only if it was sent after the decision that would have stopped it. (Slightly too low:
    while a block is being decided, a rate limit from before is not counted.)"""
    classes = {truth: {c: 0 for c in CLASSES} for truth in ("attack", "benign")}
    risks = {truth: {r: 0 for r in RISKS} for truth in ("attack", "benign")}
    n = {truth: {"flows": 0, "protected": 0, "stopped": 0, "by_block": 0, "by_limit": 0} for truth in ("attack", "benign")}
    for r in rows:
        truth = "attack" if r["is_attack"] else "benign"
        classes[truth][r["class"]] += 1
        risks[truth][r["risk"]] += 1
        n[truth]["flows"] += 1
        n[truth]["protected"] += r["protected"]
        if r["stopped_by"] and (scored is None or r["sent"] > scored[r["because_of"]]):
            n[truth]["stopped"] += 1
            n[truth]["by_" + r["stopped_by"]] += 1
    for v in n.values():
        v["share_of_all"] = share(v["stopped"], v["flows"])
        v["share_of_unprotected"] = share(v["stopped"], v["flows"] - v["protected"])
    return {"classes": classes, "risks": risks, "stopped": n}
