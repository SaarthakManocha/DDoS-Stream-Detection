# DDoS Stream Detection

A Kafka and Spark pipeline that classifies network flows as benign or DDoS attack,
first offline and then as a live stream. Built for the sixth-semester Big Data
Analytics course at CBIT Hyderabad by Saarthak Manocha.

> **Status, 23 December 2026:** both days of the real dataset, 70.4 million flows, are
> cleaned and sampled. The models have not been evaluated on it yet, so there are no
> detection results to report. See [progress](docs/progress.md) and
> [tasks](docs/tasks.md).

## The problem

The project starts from Ahmad et al., *DDoS Attacks Detection and Prevention on
Real-Time Streaming Data Using Machine Learning Methods With Kafka and Apache Spark*
(IEEE Access, vol. 14, 2026), and takes a stricter approach to evaluation:

- **Accuracy is misleading here.** Published counts for CICDDoS2019 give about
  70 million flows, of which only about 114,000 are benign. Labelling everything
  "attack" would score about 99.8%. Models are compared with that baseline and judged
  on benign recall, false positive rate and recall for each attack type.
- **The paper's figures are not used as targets.** Its reported metrics do not match
  its own confusion matrices. See [paper notes](docs/paper-notes.md).
- **Unseen traffic matters.** A planned test trains on one capture day and tests on
  the other, which includes an attack type missing from the first.

## How it works

```mermaid
flowchart LR
    A[CICDDoS2019 CSVs] --> B[prepare_data.py<br/>clean and sample]
    B --> C[(Parquet)]
    C --> D[train.py<br/>Logistic Regression,<br/>Random Forest]
    D --> E[(Saved pipeline)]
    D --> F[(Held-out flows)]
    F --> G[replay.py]
    G --> H{{Kafka topic: flows}}
    H --> I[stream_score.py<br/>Spark Structured Streaming]
    E --> I
    I --> J[Live predictions<br/>and latency]
    J -.planned.-> K[Dashboard and<br/>simulated block list]
```

It runs on one laptop: one Kafka broker and Spark in local mode, both in Docker.
It is a single-node setup, not a cluster. The demo replays recorded flows. It never
generates or sends attack traffic.

## Progress

| Stage | State |
|---|---|
| Environment: Docker, Spark, Kafka | Working |
| Dataset: 18 CSV files, about 31 GB | Downloaded, checksums passed |
| Data preparation | Done on real data: 70,427,637 flows read, 1,814,827 kept ([counts](docs/processed_counts.csv)) |
| Logistic Regression and Random Forest | Written, tested on made-up rows |
| Kafka replay and live scoring | Written, tested on made-up rows |
| First training run on real data | Next |
| XGBoost, dashboard, unseen-day test, throughput test | Planned |

## Run it

You need Docker Desktop, about 40 GB of free disk space, and the dataset.

1. Get the CSV archives from the
   [CICDDoS2019 page](https://www.unb.ca/cic/datasets/ddos-2019.html) (free
   registration). Extract both into `data/raw`, giving `data/raw/01-12` and
   `data/raw/03-11`.
2. Build the image and check the environment:

   ```
   docker compose build
   docker compose run --rm spark python src/check_env.py
   ```

3. Prepare the data, then train:

   ```
   docker compose run --rm spark python src/prepare_data.py
   docker compose run --rm spark python src/train.py
   ```

   Add `--days 01-12` to the first command to prepare one day only.

4. Run the live demo:

   ```
   docker compose up -d --wait kafka
   docker compose run --rm spark python src/stream_score.py
   ```

   When it prints `READY`, open a second terminal:

   ```
   docker compose run --rm spark python src/replay.py --rate 200 --rows 5000
   ```

   Stop Kafka afterwards with `docker compose down`.

**No dataset?** The unit tests use small made-up rows:

```
docker compose run --rm spark python -m unittest discover -s tests
```

## Repository

| Path | Contents |
|---|---|
| `src/prepare_data.py` | Cleans the CSVs, samples each attack type, saves Parquet |
| `src/check_prepared.py` | Checks the prepared data for gaps and unreadable times |
| `src/train.py` | Trains and evaluates the models with a time-based split |
| `src/replay.py` | Sends held-out flows to Kafka at a fixed rate |
| `src/stream_score.py` | Scores flows live and reports latency |
| `src/check_env.py`, `src/check_kafka.py` | Environment and Kafka checks |
| `tests/` | Unit tests and a made-up data generator |
| `docs/architecture.md` | Design and evaluation decisions |
| `docs/dataset.md` | Dataset source, size and quirks |
| `docs/paper-notes.md` | Problems found in the base paper |
| `docs/progress.md`, `docs/tasks.md` | Work log and plan |
| `CLAUDE.md`, `docs/handoff.md` | Instructions and notes for Claude, the AI assistant used to build this |

The dataset, trained models and the paper's PDF are not in the repository.

## References

- J. Ahmad et al., "DDoS Attacks Detection and Prevention on Real-Time Streaming Data
  Using Machine Learning Methods With Kafka and Apache Spark," *IEEE Access*, vol. 14,
  2026. [doi:10.1109/ACCESS.2026.3696041](https://doi.org/10.1109/ACCESS.2026.3696041)
- I. Sharafaldin, A. H. Lashkari, S. Hakak and A. A. Ghorbani, "Developing Realistic
  Distributed Denial of Service (DDoS) Attack Dataset and Taxonomy," *IEEE ICCST*, 2019.
- Flow counts: [arXiv:2306.17190](https://arxiv.org/abs/2306.17190), Table III.
