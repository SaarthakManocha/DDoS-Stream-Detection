"""Stage 4: running totals of the live demo and the page that shows them.

Not run by itself: src/stream_score.py starts it. src/live_alert.py uses serve() for its own page. Standard library only, and the page loads nothing
from the internet. The block list and the responses are simulated: nothing is blocked.
"""
import json
import os
import statistics
import threading
import time
from collections import Counter, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from respond import LASTS

WINDOW = 3  # seconds the flow rate is averaged over; Spark delivers flows about once a second
HISTORY = 120  # seconds shown in the charts
LISTED = 8  # block list rows sent to the page
PAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboard.html")


class Totals:
    """What has been scored so far. The terminal and the page both read it, so they cannot disagree."""

    def __init__(self, model="", response=False):
        self.lock = threading.Lock()  # Spark's callback writes while the web server reads
        self.model, self.ready = model, False
        self.scored = self.attacks = self.flagged = self.missed = self.false_alarms = 0
        self.waits, self.batches, self.blocked = [], [], {}
        self.classes, self.risks, self.stopped = Counter(), Counter(), Counter()
        self.sources, self.latest, self.clock = {}, deque(maxlen=LISTED), 0
        self.response = response
        self.warm_up = 0  # flows that only warmed Spark up; counted nowhere

    def add(self, rows, waits, now):
        """Add one batch of (source_ip, is_attack, prediction) and return its own counts."""
        flagged = [(ip, truth) for ip, truth, said in rows if said == 1]
        missed = sum(truth == 1 and said == 0 for _, truth, said in rows)
        false_alarms = sum(truth == 0 for _, truth in flagged)
        with self.lock:
            self.scored += len(rows)
            self.attacks += sum(truth == 1 for _, truth, _ in rows)
            self.flagged += len(flagged)
            self.missed += missed
            self.false_alarms += false_alarms
            self.waits += waits
            self.batches.append((now, len(rows), statistics.median(waits), max(waits)))
            # The plain rule: the source of every flagged flow. No label or known address is used.
            for ip, truth in flagged:
                entry = self.blocked.setdefault(ip, [0, 0])
                entry[0] += 1
                entry[1] += truth == 0
        return len(flagged), missed, false_alarms

    def add_response(self, decided):
        """decided: what src/respond.py said about each flow of one batch, in sending order."""
        with self.lock:
            for d in decided:
                self.clock = d["sent"]
                self.classes[d["class"]] += 1
                self.risks[d["risk"]] += 1
                truth = "attack" if d["is_attack"] else "benign"
                if d["stopped_by"]:
                    self.stopped[truth] += 1
                if d["risk"] in ("medium", "high") or d["stopped_by"]:
                    s = self.sources.setdefault(d["source"], {"ip": d["source"], "flagged": 0, "false_alarms": 0, "stopped": 0,
                                                              "stopped_benign": 0, "protected": d["protected"], "kind": None, "since": 0})
                    s["flagged"] += d["class"] != "normal"
                    s["false_alarms"] += d["class"] != "normal" and not d["is_attack"]
                    s["stopped"] += bool(d["stopped_by"])
                    s["stopped_benign"] += bool(d["stopped_by"]) and not d["is_attack"]
                    if d["starts"]:
                        s.update(kind=d["starts"], since=d["sent"])
                self.latest.appendleft({"source": d["source"], "class": d["class"], "type": d["type"] if d["class"] == "known" else "",
                                        "risk": d["risk"], "action": d["action"], "truth": d["attack"]})

    def response_snapshot(self):
        def state(s):
            left = s["since"] + LASTS - self.clock
            return "protected" if s["protected"] else s["kind"] if s["kind"] and left > 0 else "ended"
        sources = sorted(self.sources.values(), key=lambda s: (-s["stopped"], -s["flagged"]))
        return {"classes": self.classes, "risks": self.risks, "stopped_attack": self.stopped["attack"],
                "stopped_benign": self.stopped["benign"], "sources_total": len(sources),
                "sources": [{**{k: s[k] for k in ("ip", "flagged", "false_alarms", "stopped", "stopped_benign")}, "state": state(s)}
                            for s in sources[:LISTED]], "latest": list(self.latest)}

    def rate(self, at):
        return sum(n for t, n, _, _ in self.batches if at - WINDOW < t <= at) / WINDOW

    def snapshot(self, now):
        with self.lock:
            out = {"model": self.model, "ready": self.ready, "warm_up": self.warm_up, "scored": self.scored,
                   "attacks": self.attacks, "flagged": self.flagged, "missed": self.missed,
                   "false_alarms": self.false_alarms, "window": WINDOW, "rate": self.rate(now),
                   "latency_median": None, "latency_max": None, "rates": [], "batches": [],
                   "response": self.response_snapshot() if self.response else None,
                   "blocked_total": len(self.blocked),
                   "blocked": [{"ip": ip, "flagged": n, "false_alarms": wrong} for ip, (n, wrong) in
                               sorted(self.blocked.items(), key=lambda x: -x[1][0])[:LISTED]]}
            if self.batches:
                first = self.batches[0][0]
                elapsed = now - first
                points = [*range(max(0, int(elapsed) - HISTORY), int(elapsed) + 1), round(elapsed, 1)]
                out.update(
                    latency_median=statistics.median(self.waits), latency_max=max(self.waits),
                    rates=[(s, self.rate(first + s)) for s in points],
                    batches=[(round(t - first, 1), n, mid, top) for t, n, mid, top in self.batches
                             if t >= now - HISTORY])
        return out


def serve(totals, port, page=PAGE):
    """Serve the page from a background thread. Without it the terminal output still works."""
    with open(page, "rb") as f:
        page = f.read()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/":
                body, kind = page, "text/html; charset=utf-8"
            elif self.path == "/state":
                body, kind = json.dumps(totals.snapshot(time.time())).encode(), "application/json"
            else:
                return self.send_error(404)
            self.send_response(200)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass  # keep the terminal for the scores

    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)  # docker publishes it on 127.0.0.1 only
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server
