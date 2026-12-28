"""T23: the parts that the search for a better detector and its final test share. No Spark in here.

What the rules in docs/handoff.md (2026-12-28, phase 2) leave open was decided here, before the first run:
- Penalty: Spark's regParam, on scaled columns. In scikit-learn that is C = 1 / (penalty * sum of the row weights).
- Row weights as in phase 1 (train.add_weights): both classes get the same total weight.
- Usable columns (F4, F5): no identifiers, labels or ports; not fwd_header_length_1, a copy that the other network's files lack; no column with
  only one value on 01-12; no exact copy of an earlier column on 01-12.
- Log scale: sign(x) * log(1 + |x|), because some sizes are negative by a fault of the flow tool. For every column except ports, port
  groups, protocol, flags and down_up_ratio.
- Missing values become the median. Median, mean and standard deviation come from the rows the model is fitted on.
- Random Forest has 50 trees and XGBoost learns at its default rate, as in T17.
- Logistic Regression runs until no slope is above 0.00001, 20,000 steps at most. (3,000 were too few for one of 12 timed fits; changed before any
  score was looked at.)
- A flow is an attack if its score is above the cut-off, not equal to it.
- The cut-off for 0.5% false alarms is read off benign flows that the model has not been trained on.
- "Attack only if both say so" is the smaller of the two scores against one cut-off.
"""
import time
import warnings

import numpy as np

from paper_models import FEATURES as PAPER, PORT
from train import FINGERPRINTS, NOT_FEATURES, PORTS

DUPLICATE = "fwd_header_length_1"
PORT_GROUPS = {"port_0_1023": (0, 1023), "port_1024_49151": (1024, 49151), "port_49152_up": (49152, 65535)}
NOT_LOGGED = {"protocol", "down_up_ratio", *PORTS, *PORT_GROUPS}
FALSE_ALARM_RATE = 0.005
CUTOFFS = ("0.5", "0.5% false alarms")
LR, RF, XGB = "logistic_regression", "random_forest", "xgboost"
MEAN, BOTH = "mean_of_both", "only_if_both"
FAMILIES = {LR: [{"penalty": p, "log": log} for log in (False, True) for p in (0, 0.001, 0.1)],
            RF: [{"depth": d, "rows_per_leaf": r} for d in (10, 20) for r in (1, 50)],
            XGB: [{"depth": d, "trees": t, "weight_per_leaf": w} for d in (4, 6, 8) for w in (1, 50) for t in (100, 300)]}
TREES = 50                     # Random Forest
MAX_STEPS, TOLERANCE = 20000, 1e-5  # Logistic Regression: settled when no slope is larger than the tolerance


def usable_columns(table):
    """All columns a model may use, without ports."""
    kept = []
    for c in table.columns:
        if c in NOT_FEATURES | PORTS | {DUPLICATE} or table[c].nunique(dropna=True) < 2:
            continue
        if not any(table[c].equals(table[k]) for k in kept):
            kept.append(c)
    return kept


def feature_sets(usable):
    no_port = [c for c in PAPER if c != PORT]
    return {"F1": list(PAPER), "F2": no_port, "F3": no_port + list(PORT_GROUPS), "F4": list(usable),
            "F5": [c for c in usable if c not in FINGERPRINTS]}


def add_port_groups(table):
    for name, (low, high) in PORT_GROUPS.items():
        table[name] = table[PORT].between(low, high).astype("float64")
    return table


def is_logged(column):
    return column not in NOT_LOGGED and not column.endswith(("_flags", "_flag_count"))


def signed_log(x):
    return np.sign(x) * np.log1p(np.abs(x))


class Preparation:
    """Fill, log if asked for, scale. Learns from the rows given to it and from nothing else."""

    def __init__(self, x, columns, log):
        self.columns, self.log = columns, np.array([log and is_logged(c) for c in columns])
        self.median = np.nanmedian(x, axis=0)
        x = self.fill_and_log(x)
        self.mean, self.std = x.mean(axis=0), x.std(axis=0, ddof=1)
        self.std[self.std == 0] = 1.0

    def fill_and_log(self, x):
        x = np.where(np.isnan(x), self.median, x)
        x[:, self.log] = signed_log(x[:, self.log])
        return x

    def __call__(self, x):
        return (self.fill_and_log(x) - self.mean) / self.std


def class_weights(y):
    attacks = y.sum()
    return np.where(y == 1, len(y) / (2 * attacks), len(y) / (2 * (len(y) - attacks)))


def sigmoid(x):
    return 1 / (1 + np.exp(-np.clip(x, -700, 700)))


class Fitted:
    """A trained model with its preparation. score() is the log-odds for Logistic Regression and XGBoost: a probability would round to
    exactly 1 for sure attacks. It is the probability for Random Forest."""

    def __init__(self, family, setting, prepare, model, notes):
        self.family, self.setting, self.prepare, self.model, self.notes = family, setting, prepare, model, notes

    def score(self, x, trees=None):
        x = self.prepare(x)
        if self.family == LR:
            return self.model.decision_function(x)
        if self.family == RF:
            return self.model.predict_proba(x)[:, 1]
        return self.model.predict(x, output_margin=True, iteration_range=(0, trees or self.setting["trees"])).astype("float64")


def fit(family, setting, columns, x, y, seed, threads):
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.linear_model import LogisticRegression
    from xgboost import XGBClassifier
    prepare, weight, notes = Preparation(x, columns, setting.get("log", False)), class_weights(y), {}
    if family == LR:
        penalty = setting["penalty"]
        model = LogisticRegression(penalty="l2" if penalty else None, C=1 / (penalty * weight.sum()) if penalty else 1.0,
                                   solver="newton-cholesky", max_iter=MAX_STEPS, tol=TOLERANCE)
    elif family == RF:
        model = RandomForestClassifier(n_estimators=TREES, max_depth=setting["depth"], min_samples_leaf=setting["rows_per_leaf"],
                                       max_features="sqrt", n_jobs=threads, random_state=seed)
    else:
        model = XGBClassifier(n_estimators=setting["trees"], max_depth=setting["depth"], min_child_weight=setting["weight_per_leaf"],
                              n_jobs=threads, random_state=seed)
    ready = prepare(x)
    start = time.perf_counter()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        model.fit(ready, y, sample_weight=weight)
    seconds = time.perf_counter() - start
    if family == LR:
        said = " ".join(str(w.message) for w in caught)
        notes = {"newton_steps": int(np.max(model.n_iter_)), "settled": "failed to converge" not in said,
                 "second_method": "lbfgs" in said}  # Newton's method gives up when columns say the same; then L-BFGS takes over
    fitted = Fitted(family, setting, prepare, model, notes)
    fitted.seconds = seconds  # the training alone, without filling and scaling, as T20 measured it
    return fitted


def middle(family):
    """The score that means a probability of 0.5."""
    return 0.0 if family in (LR, XGB, BOTH) else 0.5


def combine(kind, first, second):
    """Scores of Logistic Regression and XGBoost, as log-odds, into one."""
    return np.minimum(first, second) if kind == BOTH else (sigmoid(first) + sigmoid(second)) / 2


def cutoff_for(benign_scores, rate=FALSE_ALARM_RATE):
    """The lowest cut-off that flags at most this share of the given benign flows."""
    ordered = np.sort(benign_scores)[::-1]
    return float(ordered[int(rate * len(ordered))])


def verdict(new, old):
    """new, old: one (false alarms, missed attacks) pair per seed. The rule was fixed in handoff.md before any run."""
    new, old = np.array(new), np.array(old)
    change = np.sign(np.median(new, axis=0) - np.median(old, axis=0))
    if (change == -1).all():
        apart = new.max(axis=0) < old.min(axis=0)
        return "better" if apart.any() else "not better: both medians are lower, but both ranges overlap"
    return "trade" if set(change) == {-1, 1} else "not better"
