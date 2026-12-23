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
- [ ] T5 (stretch) Replay into Kafka, score with Spark Structured Streaming.
      Done when: predictions print live from a clean start.
- [ ] T6 Progress slides (content from the chat).

## After 4 January
- [ ] T7  XGBoost (`xgboost.spark`; add dependencies to requirements.txt).
- [ ] T8  Dashboard: attack rate, latency, simulated block list.
- [x] T9  Unseen-day test: train on 01-12, test on 03-11, report per attack type.
- [ ] T10 Throughput test: latency against input rate.
- [ ] T11 Final report and slides.
