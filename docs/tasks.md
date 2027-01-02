# Tasks

## Before 4 January
- [x] T0 (owner) Install and open Docker Desktop.
      Done when: `docker run hello-world` works.
- [x] T1 Get CSV archives (see dataset.md). Needs owner's OK for the form.
      Done when: CSVs are in data/raw/01-12 and data/raw/03-11.
- [x] T2 `docker compose build`.
      Done when: PySpark starts inside the container.
- [x] T3 Review and run src/prepare_data.py on real data.
      Done when: docs/processed_counts.csv holds the class counts for both days.
- [x] T4 Logistic Regression and Random Forest baselines.
      Done when: one command prints confusion matrix, attack precision/recall/F1,
      benign recall and false positive rate, next to an "always attack" baseline.
- [x] T5 (stretch) Replay into Kafka, score with Spark Structured Streaming.
      Done when: predictions print live from a clean start.

## Extension: does it survive a new network and a crash?
Order: T7, T12, T13, T15, T14. Rules fixed 2026-12-24.
- [x] T7  XGBoost, the paper's best model (`xgboost.spark`; add dependencies to requirements.txt).
      Done when: same-day and unseen-day scores sit beside the other two models.
- [x] T12 New network, model unchanged: train on 01-12, test on CSE-CIC-IDS2018 DDoS days.
      Done when: per-attack recall and false positive rate are reported for all three models.
- [x] T13 The improvement: add 20-02 of the new network to training. Test on test set N (benign from 22-02,
      attacks from 21-02) and on 03-11. Done when: before, after and control are in one table.
- [x] T15 Watch the crowd: count flows per target address in short windows and flag unusual jumps.
      Done when: attack windows caught, false alarms per hour and time to first alert are reported per day.
      Only 20-02 could be scored: 01-12 and 03-11 have no 10-minute calm period.
- [x] T14 Crash test: kill the scorer mid-stream, restart it, account for every flow.
      Done when: a script shows flows sent, scored, lost and scored twice.
- [x] T16 Live alert: run the per-target counter on the stream while replaying the start of the 20-02 HTTP flood.
      Done when: the page shows the alert, and its time and counts match the offline run.
      The window and counts match; the live alert comes 6 to 8 s after that window ends.

## Phase 1: build the paper completely
Order as listed. Rules fixed 2026-12-25, night. Finished when every row of paper-coverage.md is done.
- [x] T17 The paper's 20 features and six models, its metrics and figures, and docs/system-config.md.
      Done when: all six models are in one table for the same day and the unseen day, beside the paper's Table 4.
      Reviewed and accepted 2026-12-25.
- [x] T20 With and without Kafka and Spark: all six models on the live stream, and training time against scikit-learn.
      Done when: batch and stream predictions are compared flow by flow, and training times are in one table.
      Reviewed and accepted 2026-12-25.
- [x] T21 Normal, known or unknown; low, medium or high risk; simulated response.
      Done when: time to block and the shares of attack and benign flows stopped are reported.
      Reviewed and accepted 2026-12-26. "Unknown" does not separate Portmap.
- [x] T22 Hadoop storage (HDFS) between preprocessing and training.
      Done when: training from HDFS gives the same results as from local files.
      Accepted 2026-12-27, although one Logistic Regression run missed the rule fixed beforehand: local files alone vary in the same way.
- [x] T10 Throughput, queue length and scaling with threads.
      Done when: the highest rate that passes, the check of Little's law and the scaling are reported.
      Reviewed and accepted 2026-12-28. 12 extra runs were added after the planned 39.
- [x] T19 The complete system starts with one command. Rules fixed 2026-12-28.
      Done when: three starts in a row work without help. Then tag `paper-complete`.
      Reviewed and accepted 2026-12-28. Tag `paper-complete` set.

## Phase 2: improve the algorithms (after phase 1)
Order as listed. Rules fixed 2026-12-28, phase 2. Measured against the tag `paper-complete`.
- [x] T23 A better detector: features, settings and combined models, chosen on 01-12 only.
      Done when: the chosen model and the paper's six stand in one table with 5 seeds each, on the unseen day.
      Reviewed and accepted 2026-12-28. Result by the rule: a trade, not an improvement.
- [x] T26 Set the cut-off from normal traffic of the network being watched. Rules fixed 2026-12-28, T26.
      Done when: all models stand in one table with their old and their new cut-off, on 03-11 and on 20-02.
      Reviewed and accepted 2026-12-28. Fails on 20-02, a trade on 03-11.
- [x] T18 Count packets as well as flows per target, on 20-02 (a repair on a known case). Rules fixed 2026-12-28, T18.
      Done when: flows, packets and either one are compared, false alarms included, for both ways of dating a flow.
      Reviewed and accepted 2026-12-29. All UDP flood windows caught, over 1,100 false alarms instead of 37, so it stays offline.
- [x] T25 A faster scorer: the tasks write the results themselves. Rules fixed 2026-12-29, T25.
      Done when: four variants are timed side by side, no flow is lost and no prediction differs.
      Reviewed and accepted 2026-12-29. V3 (tasks write, batches of 50,000) is 1.41 times as fast with 4 threads; writing from the tasks alone is no clear gain.
- [x] T27 Give the models context: how much traffic a flow's target gets. Last experiment. Rules fixed 2026-12-29, T27.
      Done when: flow only, context only and both stand in one table with the counting rules, on 03-11 and 20-02.
      Reviewed and accepted 2026-12-29. Context helps both models on 20-02 by the rule, but both stay far behind counting (0.52 and 0.66 against 0.995). A repair on a known case.
      Building is finished with this. Phase 3 follows.
- T24 Recognise unknown attacks: not done, future work.

## Phase 2b: a detector of our own, tested on two more networks
Rules in detector-plan.md, fixed 2026-12-30 before any test run.
- [x] T28 Build the two-stage detector and its rivals, set them on 20-02 only, freeze them.
      Done when: all 32 settings are in one table, the unit tests pass and the tag `detector-frozen` is pushed.
      Run and reviewed 2026-12-30. Version 1 was set to flows and packets, margin 0, one window: both floods caught, 74 false alarms against 37 for counting flows.
      Version 2 (finer margins, stage 2 to the target's own level, rivals set too), 2026-12-31: margin 0.75, 1 false alarm. Tag `detector-frozen-2`.
- [x] T29 One run on CIC-IDS2017 and BOUN.
      Done when: detector and rivals stand in one table per network, with the verdicts of the plan.
      Run 2026-12-31, reviewed and accepted. Works on BOUN, not on CIC-IDS2017 (44 of 50 windows, 45 needed). Not better than counting flows.
- [x] T30 What each part contributes, and the live version.
      Done when: one table of the parts, one of the window lengths, and a live run whose counts, alerts and marked sources equal the offline run.
      Run 2027-01-01, reviewed and accepted. Packets add nothing on the two new networks. Live equals offline; alerts after 22.6 and 130.3 seconds.

- [x] T31 The demo shows the two-stage detector and explains itself; README updated.
      Done when: three starts in a row work and the page can be understood without help.
      Run 2027-01-01, reviewed and accepted. Eight start and stop tests passed. Whether the page is clear to a newcomer has to be judged by a person.

- [x] T32 New look for the live pages: light, one panel at first, the rest behind tabs. Asked for by the owner.
      Done when: the first view fits a 1366 x 768 laptop, every warning is kept, and a real run of parts 1, 2 and 3 equals offline.
      Run 2027-01-02, all three met, accepted by the owner.

## Phase 3: the research paper
- [ ] T11 Paper for the faculty: setup, system configuration, results tables, inferences, improvements over the original.
- [ ] T6 Slides.

## Done earlier
- [x] T8  Dashboard: attack rate, latency, simulated block list.
- [x] T9  Unseen-day test: train on 01-12, test on 03-11, report per attack type.
