"""Run: docker compose run --rm --no-deps spark python -m unittest discover -s tests -p "test_detector.py"
Made-up rows only. They check the code and say nothing about real traffic."""
import os
import sys
import unittest

import numpy as np
import pandas as pd

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import detector as d
import final_detector as final
import search_detector as s


def flows(n=2000, seed=0):
    random = np.random.default_rng(seed)
    y = random.integers(0, 2, n)
    x = random.normal(size=(n, 3)) + y[:, None] * [1.0, -0.5, 0.0]
    x[:, 1] = np.exp(x[:, 1] * 3)
    x[::50, 2] = np.nan
    return x, y


COLUMNS = ["flow_iat_mean", "flow_bytes_s", "ack_flag_count"]


class Detector(unittest.TestCase):
    def test_columns(self):
        table = pd.DataFrame({"flow_id": ["a", "b"], "source_port": [1.0, 2], "destination_port": [80.0, 50000], "flow_duration": [1.0, 2],
                              "copy": [1.0, 2], "constant": [0.0, 0], "fwd_header_length_1": [5.0, 6], "init_win_bytes_forward": [-1.0, 9]})
        usable = d.usable_columns(table)
        self.assertEqual(usable, ["flow_duration", "init_win_bytes_forward"])
        sets = d.feature_sets(usable)
        self.assertEqual([len(sets[k]) for k in ("F1", "F2", "F3")], [20, 19, 22])
        self.assertNotIn("destination_port", sets["F3"])
        self.assertEqual(sets["F5"], ["flow_duration"])
        groups = d.add_port_groups(pd.DataFrame({"destination_port": [0.0, 1023, 1024, 49151, 49152, 65535]}))[list(d.PORT_GROUPS)]
        self.assertEqual(groups.to_numpy().argmax(axis=1).tolist(), [0, 0, 1, 1, 2, 2])
        self.assertTrue((groups.sum(axis=1) == 1).all())
        self.assertEqual([d.is_logged(c) for c in (*COLUMNS, "destination_port", "fwd_psh_flags", "protocol", "port_0_1023")],
                         [True, True, False, False, False, False, False])

    def test_preparation_learns_from_its_own_rows_only(self):
        x = np.array([[1.0, -3.0, np.nan], [3.0, 7.0, 1.0], [5.0, 0.0, 3.0]])
        prepare = d.Preparation(x, COLUMNS, log=True)
        done = prepare(x)
        np.testing.assert_allclose(done.mean(axis=0), 0, atol=1e-12)
        np.testing.assert_allclose(done.std(axis=0, ddof=1), 1)
        self.assertEqual(prepare.median[2], 2.0)
        other = prepare(np.array([[1.0, -3.0, 2.0]]))
        np.testing.assert_allclose(other[0], done[0])
        np.testing.assert_allclose(d.signed_log(np.array([-3.0, 0, 3])), [-np.log(4), 0, np.log(4)])

    def test_penalty_is_the_one_of_spark(self):
        """At the optimum: slope of the weighted mean loss = -penalty * coefficient."""
        x, y = flows()
        model = d.fit(d.LR, {"penalty": 0.1, "log": False}, COLUMNS, x, y, 42, 1)
        weight, scaled = d.class_weights(y), model.prepare(x)
        slope = (weight * (d.sigmoid(model.score(x)) - y)) @ scaled / weight.sum()
        np.testing.assert_allclose(slope, -0.1 * model.model.coef_[0], atol=2e-5)
        self.assertTrue(model.notes["settled"])
        self.assertAlmostEqual(weight[y == 1].sum(), weight[y == 0].sum())

    def test_unpenalised_fit_with_two_equal_columns_settles(self):
        x, y = flows()
        x = np.column_stack([x[:, :2], x[:, 0]])
        model = d.fit(d.LR, {"penalty": 0, "log": False}, COLUMNS, x, y, 42, 1)
        self.assertTrue(model.notes["settled"])
        self.assertTrue(np.isfinite(model.score(x)).all())

    def test_first_trees_are_the_shorter_model(self):
        x, y = flows()
        setting = {"depth": 4, "trees": 300, "weight_per_leaf": 1}
        long = d.fit(d.XGB, setting, COLUMNS, x, y, 42, 1)
        short = d.fit(d.XGB, {**setting, "trees": 100}, COLUMNS, x, y, 42, 1)
        np.testing.assert_array_equal(long.score(x, 100), short.score(x))
        self.assertTrue((long.score(x) != short.score(x)).any())

    def test_cutoff(self):
        scores = np.arange(1000.0)
        self.assertEqual((scores > d.cutoff_for(scores)).sum(), 5)
        self.assertEqual((np.ones(1000) > d.cutoff_for(np.ones(1000))).sum(), 0)
        self.assertEqual((np.arange(796.0) > d.cutoff_for(np.arange(796.0))).sum(), 3)

    def test_combinations(self):
        first, second = np.array([3.0, 3, -3]), np.array([3.0, -1, -3])
        self.assertEqual((d.combine(d.BOTH, first, second) > d.middle(d.BOTH)).tolist(), [True, False, False])
        self.assertEqual((d.combine(d.MEAN, first, second) > d.middle(d.MEAN)).tolist(), [True, True, False])

    def test_verdict(self):
        old = [(500, 796), (503, 788), (500, 796)]
        self.assertEqual(d.verdict([(400, 700)] * 3, old), "better")
        self.assertEqual(d.verdict([(499, 700), (502, 800), (480, 750)], old),
                         "not better: both medians are lower, but both ranges overlap")
        self.assertEqual(d.verdict([(400, 900)] * 3, old), "trade")
        self.assertEqual(d.verdict([(600, 900)] * 3, old), "not better")
        self.assertEqual(d.verdict(old, old), "not better")


class Search(unittest.TestCase):
    def table(self):
        n = 1000
        return pd.concat([pd.DataFrame({"attack": t, "is_attack": int(t != "benign"), "timestamp": pd.date_range("2018-12-01", periods=n, freq="s").astype(str)})
                          for t in ("benign", "dns", "webddos")], ignore_index=True)

    def test_folds_leave_every_type_out_once(self):
        types = ["dns", "ldap", "mssql", "netbios", "ntp", "snmp", "ssdp", "syn", "tftp", "udp", "udplag", "webddos"]
        dealt = s.deal(types)
        self.assertEqual([t for t in types if dealt[t] == 0], ["dns", "ntp", "tftp"])
        self.assertEqual([list(dealt.values()).count(f) for f in range(4)], [3, 3, 3, 3])

    def test_parts_and_sample(self):
        table = self.table()
        part = s.parts(table)
        benign = part[:1000]
        self.assertEqual([(benign == p).sum() for p in (s.TRAINING, s.CUTOFF, s.TEST)], [630, 70, 300])
        self.assertTrue((np.diff(benign) >= 0).all())  # by time: training, cut-off, test
        self.assertEqual((part[1000:] == s.CUTOFF).sum(), 0)
        rows = s.sample(table, part, 42)
        chosen = table.iloc[rows].groupby("attack").size()
        self.assertEqual(chosen.to_dict(), {"benign": 200, "dns": 200, "webddos": 1000})
        self.assertEqual(rows.tolist(), s.sample(table, part, 42).tolist())

    def test_no_flow_and_no_left_out_type_on_both_sides(self):
        random = np.random.default_rng(1)
        rows = {"fold": random.integers(-1, 4, 5000), "part": random.integers(0, 3, 5000)}
        for fold in range(4):
            training, cutoff, test = s.fold_rows(rows, fold)
            self.assertFalse(set(training) & set(test) | set(cutoff) & set(test) | set(training) & set(cutoff))
            self.assertNotIn(fold, rows["fold"][training])
            self.assertEqual(set(rows["fold"][test]), {-1, fold})

    def test_judge_and_rank(self):
        attack = np.array(["benign"] * 4 + ["dns"] * 2 + ["udp"] * 2)
        types, alarms = s.judge(np.array([5.0]), np.array([1.0, -1, -1, -1, 1, 1, 1, -1]), attack, d.CUTOFFS[0], 0.0)
        self.assertEqual((types, alarms), ({"dns": 0.875, "udp": 0.625}, 0.25))
        one = s.summary("F1", "m", "x", "0.5", {1: [(types, alarms)], 2: [({"dns": 1.0, "udp": 1.0}, 0.0)]}, 3)
        self.assertAlmostEqual(one["score"], 0.875)
        self.assertEqual((one["worst_type"], one["worst"]), ("udp", 0.8125))
        better_worst = {**one, "worst": 0.9, "order": 9}
        self.assertEqual([c["order"] for c in s.rank([one, better_worst, {**one, "order": 1}])], [9, 1, 3])


class Final(unittest.TestCase):
    def flows(self, n=3000):
        x, y = flows(n)
        table = pd.DataFrame(x, columns=["flow_duration", "flow_bytes_s", "min_packet_length"])
        table["destination_port"] = np.random.default_rng(3).integers(0, 65536, n).astype(float)
        table["attack"], table["is_attack"] = np.where(y == 1, "dns", "benign"), y
        table["timestamp"] = pd.date_range("2018-12-01", periods=n, freq="s").astype(str)
        return d.add_port_groups(table)

    def test_tuned_cut_off_uses_the_last_tenth_of_the_benign_flows_and_does_not_train_on_it(self):
        table = self.flows()
        setting = {"depth": 4, "trees": 100, "weight_per_leaf": 1}
        winner = {"kind": d.XGB, "cut_off": d.CUTOFFS[1], "members": [(d.XGB, setting, ["flow_duration", "flow_bytes_s"])]}
        model = final.Detector(winner, table, 42, threads=1)
        benign = table[table["is_attack"] == 0]
        last = benign.tail(model.held_back)
        self.assertAlmostEqual(model.held_back / len(benign), 0.1, delta=0.01)
        self.assertEqual(model.rows + model.held_back, len(table))
        self.assertEqual(model.limit, d.cutoff_for(model.score(last)))
        self.assertEqual(model.flags(last).sum(), int(0.005 * len(last)))
        at_half = final.Detector({**winner, "cut_off": d.CUTOFFS[0]}, table, 42, threads=1)
        self.assertEqual((at_half.rows, at_half.held_back, at_half.limit), (len(table), 0, 0.0))

    def test_spark_pipeline_gives_the_same_answers(self):
        import tempfile
        from pyspark.ml import PipelineModel
        table = self.flows()
        columns = ["flow_duration", "flow_bytes_s", "min_packet_length", *d.PORT_GROUPS]
        setting = {"depth": 6, "trees": 100, "weight_per_leaf": 1}
        spark = final.spark_session("test")
        for cutoff in d.CUTOFFS:
            model = final.Detector({"kind": d.XGB, "cut_off": cutoff, "members": [(d.XGB, setting, columns)]}, table, 42, threads=1)
            with tempfile.TemporaryDirectory() as folder:
                final.to_spark(spark, model).write().overwrite().save(folder + "/pipeline")
                raw = table[["flow_duration", "flow_bytes_s", "min_packet_length", "destination_port"]].assign(row=range(len(table)))
                found = PipelineModel.load(folder + "/pipeline").transform(spark.createDataFrame(raw)).select("row", "prediction", "trees_raw", "probability")
                found = found.toPandas().sort_values("row")
            np.testing.assert_array_equal(found["prediction"].to_numpy() == 1, model.flags(table))
            np.testing.assert_array_equal(np.array([v[1] for v in found["trees_raw"]]), model.score(table))
            np.testing.assert_allclose(np.array([v[1] for v in found["probability"]]), d.sigmoid(model.score(table)))
        spark.stop()

    def test_winner_is_read_from_the_committed_report(self):
        winner = final.read_winner()
        self.assertIn(winner["cut_off"], d.CUTOFFS)
        for family, setting, columns in winner["members"]:
            self.assertIn(setting, d.FAMILIES[family])
            self.assertFalse({"is_attack", "inbound", "flow_id", "source_ip"} & set(columns))


if __name__ == "__main__":
    unittest.main()
