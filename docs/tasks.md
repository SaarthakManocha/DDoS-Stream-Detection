# Tasks

## Before 4 January
- [x] T0 (owner) Install and open Docker Desktop.
      Done when: `docker run hello-world` works.
- [x] T1 Get CSV archives (see dataset.md). Needs owner's OK for the form.
      Done when: CSVs are in data/raw/01-12 and data/raw/03-11; sizes noted in progress.md.
- [x] T2 `docker compose build`.
      Done when: PySpark starts inside the container.
- [x] T3 Review and run src/prepare_data.py on real data.
      Done when: docs/processed_counts.csv holds the class counts for both days.
- [x] T4 Logistic Regression and Random Forest baselines.
      Done when: one command prints confusion matrix, attack precision/recall/F1,
      benign recall and false positive rate, next to an "always attack" baseline.
- [x] T5 (stretch) Replay into Kafka, score with Spark Structured Streaming.
      Done when: predictions print live from a clean start.
- [ ] T6 Progress slides (content from the chat).

## Extension: does it survive a new network and a crash?
Order: T7, T12, T13, T15, T14. Rules are in handoff.md (2026-12-24).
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

## Build plan until 4 January
Order: T17, T18, T10, T19. Rules are in handoff.md (2026-12-25, evening).
- [ ] T17 The paper's other three models: linear SVM, Naive Bayes, K-Means.
      Done when: all six models are in one table for the same day and the unseen day.
- [ ] T18 Count packets as well as flows per target, on 20-02 (a repair on a known case, not a new test).
      Done when: flows, packets and either one are compared, false alarms included.
- [ ] T10 Throughput test: latency against input rate, several runs per rate, then 1, 4 and all cores.
      Done when: the highest rate that passes and the scaling with cores are reported.
- [ ] T19 One demo that starts with one command. Rules follow after T10.

## Later
- [x] T8  Dashboard: attack rate, latency, simulated block list.
- [x] T9  Unseen-day test: train on 01-12, test on 03-11, report per attack type.
- [ ] T11 Final report and slides.
