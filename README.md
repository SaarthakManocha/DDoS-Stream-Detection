# DDoS Stream Detection

A Kafka and Spark pipeline that classifies network flows as benign or DDoS attack,
first offline and then as a live stream. Built for the sixth-semester Big Data
Analytics course at CBIT Hyderabad by Saarthak Manocha.

> **Status, 23 December 2026:** both days of the real dataset, 70.4 million flows, are
> cleaned and sampled. Two baseline models are tested on the day they were trained on and
> on the second, unseen day. Attack recall stays high on the unseen day, but false alarms
> rise. The live demo streams recorded flows from the unseen day through Kafka and scores
> them as they arrive (preliminary). See [progress](docs/progress.md) and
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
| Logistic Regression and Random Forest | Trained and tested on real data, day 01-12 |
| Unseen-day test: train on 01-12, test on 03-11 | Done on real data |
| Kafka replay and live scoring | Runs on real data from a clean start (preliminary) |
| XGBoost, dashboard, throughput test | Planned |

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
dataset. It catches no Syn or UDPLag flows, but those are simple too: against benign flows
alone, two thresholds (ACK flag set, initial TCP window at most 7016) catch 0.9991 of Syn with no
false alarms, and a depth-2 tree catches 0.997 of UDPLag at a false positive rate of 0.081. The Syn
window is likely a fingerprint of the attack tool, not of SYN floods in general. WebDDoS can be
separated as well (depth-3 tree: recall 1.00, false positive rate 0.009); the models neglect it
because it is so rare. 75% of the test attack
flows also repeat a training flow exactly. Without them, overall scores barely change, but
Logistic Regression recall falls from 0.986 to 0.926 on DNS and from 0.999 to 0.964 on Syn. Training and testing share a day and attack types, so this is not evidence that
the models detect new attacks. The unseen-day test below is a stricter check. Full reports:
[without ports](docs/results/01-12.json), [with ports](docs/results/01-12_ports.json),
[explanation](docs/results/01-12_explained.json),
[per attack](docs/results/01-12_explained_attacks.json).

## Unseen-day results (reviewed 23 December 2026)

Trained on all of 01-12 and tested on all of 03-11: 600,909 attack and 56,965 benign flows.
The settings and the rules for this test were fixed before the scores were seen. Seed 42.

| Model | Benign recall | False positive rate | Attack recall | Portmap recall (99,599 flows) |
|---|---|---|---|---|
| Always attack | 0.0000 | 1.0000 | 1.0000 | 1.0000 |
| One rule: smallest packet over 211.5 bytes | 0.9972 | 0.0028 | 0.8012 | 0.9031 |
| Logistic Regression | 0.9935 | 0.0065 | 0.9994 | 0.9989 |
| Random Forest | 0.9848 | 0.0152 | 0.9978 | 0.9984 |

- **False alarms rise on the new day**, for Random Forest from 1 benign flow in 17,059 to 866 in
  56,965. The better model on the same day is the worse one here.
- **What the false alarms look like:** 785 of the 866 are TCP. The median one has 2 packets, lasts 3
  microseconds and has no reply. Their median score is 0.61, close to the 0.5 threshold. The six most
  common shapes (349 alarms) never occur in day 1's benign traffic. New shapes are only part of the
  answer: 93% of the false alarms have one, but so do 53% of the benign flows it got right.
- **Portmap is the only attack type not seen in training.** Both models catch it, but so does the
  one packet-size rule, nine times in ten. It is weak evidence of detecting new kinds of attack.
- **UDPLag is the weakest type:** 0.94 (Logistic Regression) and 0.92 (Random Forest) of 1,873 flows.
  It is different traffic on each day: 87% TCP on 01-12, 91% UDP on 03-11.
- **69% of the test attack flows repeat a training flow exactly**, even across days.
- **Without the TCP window and minimum segment size columns**, attack recall is 0.9989 (Logistic
  Regression) and 0.9950 (Random Forest), with false positive rates of 0.0092 and 0.0106. The scores do
  not rest on those three columns alone; other tool fingerprints may remain.
- **Limits:** this is a new day in the same dataset, not a new network. DNS, NTP, SNMP, SSDP, TFTP and
  WebDDoS do not occur on 03-11, so the WebDDoS weakness is not tested here.

Full reports: [unseen day](docs/results/01-12_to_03-11.json),
[without those columns](docs/results/01-12_to_03-11_no_fingerprints.json),
[false alarms](docs/results/01-12_to_03-11_false_alarms.json).

## Live demo (preliminary, not yet reviewed)

One run on 23 December 2026 from a clean start: 5,000 recorded 03-11 flows (seed 42) sent to Kafka at 200
per second and scored by the Logistic Regression model trained on 01-12.

| Sent | Scored | Wrong | Median latency | Maximum latency |
|---|---|---|---|---|
| 5,000 | 5,000 | 4 (2 missed attacks, 2 false alarms) | 0.88 s | 2.88 s |

Latency runs from sending a flow to having its prediction. Spark collects flows for up to a second before
scoring, so most of the median is waiting. The slowest flows were in the first batches, while Spark warmed
up. This is one demo run, not a throughput test, and the model was chosen using this same day.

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
   docker compose run --rm spark python src/train.py --test-day 03-11
   ```

   The last command is the unseen-day test. Add `--days 01-12` to the first to prepare one day only.

4. Run the live demo:

   ```
   docker compose up -d --wait kafka
   docker compose run --rm spark python src/stream_score.py
   ```

   It scores a day the model never trained on. When it prints `READY`, open a second terminal:

   ```
   docker compose run --rm spark python src/replay.py --rate 200 --rows 5000
   ```

   The scorer prints a summary and stops 60 seconds after the last flow. Stop Kafka afterwards with `docker compose down`.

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
| `src/explain_scores.py` | Checks why the scores are high: repeated flows, simple rules, one attack at a time |
| `src/explain_false_alarms.py` | Checks why Random Forest raises more false alarms on the unseen day |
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
