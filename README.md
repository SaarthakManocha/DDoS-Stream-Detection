# DDoS Stream Detection

A Kafka and Spark pipeline that classifies network flows as benign or DDoS attack,
first offline and then as a live stream. Built for the sixth-semester Big Data
Analytics course at CBIT Hyderabad by Saarthak Manocha.

> **Status, 23 December 2026:** both days of the real dataset, 70.4 million flows, are
> cleaned and sampled, and two baseline models are trained on the first day. Their
> same-day scores are near-perfect mainly because this dataset is easy to separate, so
> they are preliminary and say nothing yet about unseen traffic. See [progress](docs/progress.md) and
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
| Logistic Regression and Random Forest | Trained and tested on real data, day 01-12 (preliminary) |
| Kafka replay and live scoring | Written, tested on made-up rows |
| XGBoost, dashboard, unseen-day test, throughput test | Planned |

## Same-day results (reviewed 23 December 2026)

Trained on the earliest 70% of each attack type on day 01-12 and tested on the latest 30%:
330,030 attack and 17,059 benign flows. Ports, IP addresses and
timestamps are not used; flow duration and packet timing are. Seed 42.

| Model | Benign recall | False positive rate | Attack recall | WebDDoS recall (132 flows) |
|---|---|---|---|---|
| Always attack | 0.0000 | 1.0000 | 1.0000 | 1.0000 |
| One rule: smallest packet over 56.5 bytes | 0.9798 | 0.0202 | 0.8165 | 0.0000 |
| Logistic Regression | 0.9988 | 0.0012 | 0.9976 | 0.0000 |
| Random Forest | 0.9999 | 0.0001 | 0.9996 | 0.7348 |

**Read these with care.** The single rule already catches at least 98% of nine of the twelve
attack types, so the high scores mostly show that these attacks are easy to tell apart in this
dataset. It catches no Syn or UDPLag flows, yet both models score at least 0.999 on those, which
is not explained yet. 75% of the test attack
flows also repeat a training flow exactly. Without them, overall scores barely change, but
Logistic Regression recall falls from 0.986 to 0.926 on DNS and from 0.999 to 0.964 on Syn. Training and testing share a day and attack types, so this is not evidence that
the models detect new attacks. The unseen-day test will check that. Full reports:
[without ports](docs/results/01-12.json), [with ports](docs/results/01-12_ports.json),
[explanation](docs/results/01-12_explained.json).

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
| `src/explain_scores.py` | Checks why the scores are high: repeated flows and simple rules |
| `src/replay.py` | Sends held-out flows to Kafka at a fixed rate |
| `src/stream_score.py` | Scores flows live and reports latency |
| `src/check_env.py`, `src/check_kafka.py` | Environment and Kafka checks |
| `tests/` | Unit tests and a made-up data generator |
| `docs/results/` | Reports written by the scripts, with command, seed and date |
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
