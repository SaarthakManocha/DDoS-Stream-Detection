"""Run: docker compose run --rm spark python -m unittest tests.test_respond -v"""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import dashboard  # noqa: E402
import respond  # noqa: E402
import response_test as rt  # noqa: E402

BAD, OTHER, VICTIM = "172.16.0.5", "8.8.8.8", "192.168.50.4"


class Rules(unittest.TestCase):
    def setUp(self):
        self.engine, self.n = respond.Response(0.4), 0

    def flow(self, at, attack=0.9, sure=0.9, source=BAD):
        self.n += 1
        return self.engine.decide(self.n, source, at, attack, sure)

    def test_borders_of_class_and_risk(self):
        found = [(d["class"], d["risk"], d["action"]) for d in (
            self.flow(0, 0.299), self.flow(0, 0.3), self.flow(0, 0.499), self.flow(0, 0.5, 0.4), self.flow(0, 0.5, 0.399, OTHER))]
        self.assertEqual(found, [("normal", "none", "allow"), ("normal", "low", "allow and watch"), ("normal", "low", "allow and watch"),
                                 ("known", "medium", "log and rate-limit"), ("unknown", "high", "block")])

    def test_tenth_flagged_flow_in_ten_seconds_blocks(self):
        got = [self.flow(i * 0.5) for i in range(10)]
        self.assertEqual([d["risk"] for d in got], ["medium"] * 9 + ["high"])
        self.assertEqual((got[0]["starts"], got[9]["starts"], got[9]["why"]), ("limit", "block", "10 flagged"))
        self.assertEqual(self.flow(5)["stopped_by"], "block")

    def test_flows_ten_seconds_old_no_longer_count(self):
        for _ in range(9):
            self.flow(0)
        self.assertEqual(self.flow(10)["risk"], "medium")
        for _ in range(9):
            self.flow(0, source=OTHER)
        self.assertEqual(self.flow(9.99, source=OTHER)["risk"], "high")

    def test_limit_passes_one_in_ten_and_the_first_flow_itself(self):
        got = [self.flow(0)] + [self.flow(1, attack=0.0) for _ in range(20)]
        self.assertEqual([i for i, d in enumerate(got) if not d["stopped_by"]], [0, 10, 20])

    def test_block_lasts_sixty_seconds_and_is_not_extended(self):
        self.assertIsNone(self.flow(0, sure=0.1)["stopped_by"])
        self.assertEqual(self.flow(59.99, sure=0.1)["because_of"], 1)
        after = self.flow(60, sure=0.1)
        self.assertEqual((after["stopped_by"], after["starts"]), (None, "block"))

    def test_block_is_not_replaced_by_a_limit(self):
        self.flow(0, sure=0.1)
        self.assertIsNone(self.flow(20)["starts"])
        self.assertEqual(self.flow(21)["stopped_by"], "block")

    def test_protected_network_is_judged_but_never_stopped(self):
        got = [self.flow(0, sure=0.1, source=VICTIM) for _ in range(20)]
        self.assertEqual({(d["risk"], d["action"], d["stopped_by"], d["starts"]) for d in got}, {("high", "log only, protected", None, None)})
        self.assertFalse(self.engine.is_protected("192.168.5.4"))

    def test_sources_do_not_affect_each_other(self):
        self.flow(0, sure=0.1)
        self.assertIsNone(self.flow(1, attack=0.0, source=OTHER)["stopped_by"])


class Counting(unittest.TestCase):
    def rows(self):
        """An attacker blocked by its first flow, a benign flow from the same source, and one from elsewhere."""
        engine, rows = respond.Response(0.4), []
        for i, (source, truth, attack, sent) in enumerate([(BAD, 1, 0.9, 0.0), (BAD, 1, 0.9, 0.5), (BAD, 1, 0.9, 2.0), (BAD, 0, 0.1, 3.0),
                                                           (OTHER, 0, 0.1, 4.0), (VICTIM, 0, 0.1, 5.0)]):
            rows.append({"flow": i, "source": source, "is_attack": truth, "attack": "syn" if truth else "benign", "type": "syn", "sent": sent,
                         **engine.decide(i, source, sent, attack, 0.1)})
        return rows

    def test_stopped_flows_with_and_without_delay(self):
        rows, scored = self.rows(), {i: r + 1.0 for i, r in enumerate([0.0, 0.5, 2.0, 3.0, 4.0, 5.0])}
        now, late = respond.summary(rows)["stopped"], respond.summary(rows, scored)["stopped"]
        self.assertEqual((now["attack"]["stopped"], late["attack"]["stopped"]), (2, 1))
        self.assertEqual((now["benign"]["stopped"], now["benign"]["share_of_all"], now["benign"]["share_of_unprotected"]), (1, 0.333333, 0.5))
        self.assertEqual(rt.time_to_block(rows, scored)[BAD], {"blocked": True, "because": "unknown", "attack_flows": 3,
                         "rule_alone": {"seconds": 0.0, "flows": 1}, "with_delay": {"seconds": 1.0, "flows": 2}})
        self.assertEqual(rt.responses(rows), {"block: unknown": {"times": 1, "sources": 1, "sources_without_attack_flows": 0}})

    def test_by_type(self):
        found = respond.by_type(self.rows())
        self.assertEqual((found["syn"]["unknown_share_of_flagged"], found["benign"]["unknown_share_of_flagged"]), (1.0, None))

    def test_offline_repeats_the_live_run(self):
        live = self.rows()
        scores = {r["flow"]: {"source_ip": r["source"], "is_attack": r["is_attack"], "attack": r["attack"], "type": "syn",
                              "attack_probability": 0.9 if r["is_attack"] else 0.1, "type_probability": 0.1} for r in live}
        self.assertEqual([[r[k] for k in rt.SAME] for r in rt.offline(live, scores, 0.4)], [[r[k] for k in rt.SAME] for r in live])

    def test_page_shows_the_response_only_when_it_is_on(self):
        self.assertIsNone(dashboard.Totals().snapshot(0)["response"])
        totals = dashboard.Totals(response=True)
        totals.add_response([{**r, "attack": r["attack"]} for r in self.rows()])
        s = totals.snapshot(0)["response"]
        self.assertEqual((s["stopped_attack"], s["stopped_benign"], s["classes"]["unknown"], s["risks"]["high"]), (2, 1, 3, 3))
        self.assertEqual((s["sources"][0]["ip"], s["sources"][0]["state"], s["latest"][0]["source"]), (BAD, "block", VICTIM))


if __name__ == "__main__":
    unittest.main()
