# DDoS Stream Detection

Live detection of DDoS attacks with Apache Kafka and Apache Spark, tested on networks the models have never seen.

Solo project by **Saarthak Manocha** for the sixth-semester Big Data Analytics course at Chaitanya Bharathi Institute of Technology (CBIT), Hyderabad.

**Contents:** [In short](#in-short) · [Where it began](#where-it-began) · [What was done, step by step](#what-was-done-step-by-step) · [Architecture](#architecture) · [Data](#data) · [Results](#results) · [What did not work](#what-did-not-work) · [Limits](#limits) · [Run it](#run-it) · [Repository](#repository) · [References](#references)

## In short

A DDoS attack floods a target with traffic until real users cannot reach it. This project rebuilds a published detection system, checks its claims on 70.4 million recorded flows, and then looks for something that works better. A *flow* is the summary of one connection: how long it lasted, how many packets it had, how large they were.

| Question | Answer |
|---|---|
| Do the models work on a new day of the same network? | Yes. The best one misses 796 of 600,909 attack flows and wrongly flags 500 of 56,965 normal ones |
| Do they work on a different network? | No. The best of them scores 0.644, where 0.5 is guessing and 1 is perfect |
| What works there? | Counting flows per target, with no model: **0.995** on the same flows. It misses one of that day's two floods |
| Does our own detector work on networks it was never set on? | On one of two. On the other it caught 44 of 50 flood windows, and 45 were needed. It is not better than plain counting |
| Does it run live? | Yes. A flood of web requests is reported about 23 seconds after it starts, a flood of long, heavy flows after 130 |
| Do Kafka and Spark make detection more accurate? | No. All 120,000 live predictions compared equal the offline ones. They add a live stream and crash recovery |

The scores in the table are *balanced accuracy*: the average of the share of attack flows caught and the share of normal flows left alone. Plain accuracy is misleading here, because always answering "attack" already scores 91% on the unseen day.

> **Read the 0.995 with its conditions.** It comes from one day of one other network, it needs a calm period of that network first, and it does not see a flood made of few, very heavy flows.

## Where it began

The starting point is a 2026 paper by Ahmad et al. in *IEEE Access* [[1]](#references). It joins Kafka, Spark and six machine learning models and reports up to 95% accuracy. Reading it closely raised four doubts:

- Its percentages do not follow from the counts printed next to them ([notes](docs/paper-notes.md)).
- It does not say how training and test data were separated.
- It credits Kafka and Spark with better accuracy but does not explain how that was compared.
- It describes delay, attack response and fault tolerance but does not measure them.

The plan was therefore: build the paper's system completely, measure what it only describes, then try to improve it.

## What was done, step by step

All work took place from 22 December 2026 to 1 January 2027.

**1. Data and a first working pipeline.** Both days of CICDDoS2019 were cleaned and sampled. Logistic Regression, Random Forest and XGBoost were trained on one day and tested on the other. Recorded flows were replayed through Kafka and scored live by Spark, with a web page showing the results.

**2. A harder test.** The same models were applied to a second dataset, CSE-CIC-IDS2018, and failed. Checking that failure exposed wrong labels in the data: almost all "normal" flows of one day were the attack's own connections. Results that depended on them were withdrawn.

**3. First repair attempts.** Training on a day of the new network lowered the false alarms, but the models then missed the next attack. Counting flows per target caught the large flood within 16 seconds of data. That rule was then moved to the live stream.

**4. The complete paper.** All six models with the paper's 20 features, each with and without Kafka and Spark, Hadoop storage, attack types, risk levels, a simulated response, throughput, queue length and crash recovery. Each item is ticked off in the [coverage list](docs/paper-coverage.md), and the state is tagged `paper-complete`.

**5. Improvements.** Five more experiments: a search over 224 detectors, a cut-off set from local traffic, counting packets, a faster scorer, and traffic context as extra model inputs. The faster scorer was a clear gain. The others were trades or small gains, and they are reported that way.

**6. A detector of our own.** It counts flows and packets per target, then names the senders. It was set on one day, frozen with a tag, and run once on two more networks. Then it was taken apart to see what each part adds, and moved to the live stream.

The rules of an experiment were written down before its final run, and results were checked a second time before they were accepted. Every number, with its command, seed and report file, is in the [full results log](docs/results-log.md).

## Architecture

```mermaid
flowchart TB
    A[Recorded flows, CSV] --> B[Clean and sample<br/>Spark]
    B --> C[(Parquet<br/>local disk or HDFS)]
    C --> D[Train six models<br/>Spark MLlib, XGBoost]
    A --> N[Learn the normal level<br/>of each target]
    A --> R[Replay]
    C --> R
    R --> K{{Kafka}}
    K --> S[Spark Structured Streaming]
    S --> M[Detector 1: flow model<br/>judges each flow]
    S --> T[Detector 2: flows and packets per target,<br/>then the senders, in 10-second windows]
    D --> M
    N --> T
    M --> P[Live page: class, risk,<br/>simulated block list]
    T --> Q[Live page: alert, senders,<br/>simulated block]
```

- **Kafka** holds the flows between sender and scorer. If the scorer stops, they wait.
- **Spark** prepares the data, trains the models and scores the stream. The training steps and the live scorer share one saved pipeline, so both treat a flow the same way.
- **Detector 1** gives each flow an attack probability, a risk level and a simulated response.
- **Detector 2** needs no labelled attacks. It learns from a calm period how many flows and packets each target normally gets, and raises an alert when one of the two is far above that. Then it marks the largest senders until only the normal amount is left. A simpler rule that only counts flows came first and is the *counting flows* in the tables below.

Everything runs on one laptop in Docker, with one Kafka broker and Spark in local mode. It is a single-node setup, not a cluster. The project only replays recorded flows. It never sends attack traffic, and blocking is only simulated.

**Built with:** Python 3.11, Apache Spark 3.5.4, Apache Kafka 3.9.0, Hadoop 3.3.6, XGBoost 3.0.5, scikit-learn 1.5.2, Docker.

## Data

| Day | Dataset | Used for | Raw flows |
|---|---|---|---|
| 01-12 | CICDDoS2019 | Training | 50,063,112 |
| 03-11 | CICDDoS2019 | Test on an unseen day | 20,364,525 |
| 20-02 | CSE-CIC-IDS2018 | Test of the models on another network; design of our own detector | 7,948,748 |
| Three files of 2017 | CIC-IDS2017 [[5]](#references) | Test of our own detector | 1,448,366 |
| Two recordings | BOUN [[6]](#references) | Test of our own detector | 17,382,940 packets |

Days are written day-month. All normal flows of CICDDoS2019 were kept, and about 100,000 flows of each attack type. Counts per type are in [processed_counts.csv](docs/processed_counts.csv). The datasets are not in this repository; [dataset.md](docs/dataset.md) says where to get them.

## Results

### Unseen day, same network

The paper's six models, trained on 01-12 and tested on 03-11 (600,909 attack and 56,965 normal flows):

| Model | Accuracy | Balanced accuracy | False alarms | Missed attacks |
|---|---|---|---|---|
| Logistic Regression | 99.80% | 99.49% | 500 | 796 |
| SVM (linear) | 99.64% | 99.41% | 496 | 1,889 |
| Random Forest | 99.52% | 98.15% | 2,003 | 1,159 |
| XGBoost | 99.55% | 97.66% | 2,627 | 351 |
| Naive Bayes | 92.22% | 64.06% | 39,875 | 11,308 |
| K-Means | 25.33% | 59.10% | 33 | 491,189 |
| *Always "attack"* | *91.34%* | *50.00%* | *56,965* | *0* |

K-Means depends on its random start: other seeds give 90.72% or 91.34% accuracy. [Details](docs/results-log.md#the-papers-own-experiment-20-features-six-models-reviewed-25-december-2026)

![Confusion matrices of the six models on the unseen day](docs/figures/fig4_confusion_unseen_day.png)

### A different network

Day 20-02, 396,063 normal and 100,000 attack flows. Model figures are medians of five random seeds:

| Method | False alarms | Missed attacks | Balanced accuracy |
|---|---|---|---|
| Naive Bayes | 172,960 | 99,905 | 0.282 |
| SVM (linear) | 51,982 | 99,999 | 0.434 |
| Logistic Regression | 51,149 | 99,999 | 0.435 |
| Random Forest | 68,819 | 55,338 | 0.628 |
| XGBoost | 67,328 | 53,865 | 0.644 |
| **Counting flows per target** | **2,655** | **268** | **0.995** |

Measured in time windows, counting caught 376 of the 378 ten-second windows of the HTTP flood, with 37 false alarms in 10.3 hours. It caught none of the 49 windows of the UDP flood. The 0.995 hides that, because only 139 of the 100,000 attack flows belong to the UDP flood. [Details](docs/results-log.md#counting-flows-per-target-instead-of-judging-each-flow-reviewed-24-december-2026)

### Our own detector on two new networks

**It fails on one of the two, and it is not better than counting flows.** To pass, it had to catch 90% of the flood windows with no more false alarms than counting flows. The rules were fixed before, and the test was run once.

| Network | Method | Flood windows caught | False alarms | Passed |
|---|---|---|---|---|
| CIC-IDS2017, 60-second windows | **Our detector** | 44 of 50 (88%) | 21 | **No**, 45 needed |
| | Counting flows | 46 of 50 | 26 | |
| BOUN, 10-second windows | **Our detector** | 24 of 24 | 7 | Yes |
| | Counting flows | 24 of 24 | 78 | |

- On CIC-IDS2017 it missed weak minutes: the six windows hold 0.6% of the flood's flows. Slow attacks such as Slowloris (0 of 27 windows) are not its kind of attack.
- **Counting packets added nothing on these two networks.** It helped with one flood only, on the day the detector was designed on. Without the target's own normal level it would have done better on BOUN: the same windows, no false alarms.
- 19 of the 21 false alarms on CIC-IDS2017 are the attacked server's own answers to the attacker, which the dataset labels as normal. This was found after the test and changes no verdict.

[Test](docs/results-log.md#the-two-stage-detector-on-two-networks-it-had-never-seen-t29-reviewed-31-december-2026) · [parts and live version](docs/results-log.md#the-two-stage-detector-its-parts-the-window-length-and-live-t30-reviewed-1-january-2027)

### The live system

| Test | Result |
|---|---|
| Delay from sending a flow to its prediction | About 0.7 s in the middle, at 200 flows a second |
| Highest rate that passed every run | 4,000 flows a second; 8,000 passed 2 of 3 planned runs and 3 of 3 repeats |
| Scorer killed three times, fixed checkpoint | 0 of 5,000 flows lost |
| The same without a fixed checkpoint | 2,288 of 5,000 flows lost (46%), with no error shown |
| Our detector live against offline | Same counts, alerts and marked senders in both replays |
| Time from the first attack flow to the alert | Flood of web requests 22.6 s; flood of heavy flows 130.3 s, because its first flows end only after 120 s |
| Simulated blocking | Attacker blocked after 3.15 s; 95.1% of attack flows and 1.9% of normal flows stopped |
| Training with Spark on one laptop | Slower than without it for five of the six models |
| Faster scorer | 1.41 times the speed with 4 threads and larger batches |

The blocking result looks strong because this attack comes from a single address. A real one from thousands of addresses would need thousands of blocks.

![Delay at each sending rate](docs/figures/speed_delay.png)

## What did not work

| Attempt | What improved | What it cost |
|---|---|---|
| Best of 224 tuned detectors | Unseen day: 25 missed attacks instead of 793 | 6,862 false alarms instead of 502 |
| Cut-off set from the network's own traffic | Far fewer false alarms on the new network | Every model then misses practically every attack there |
| Adding a day of the new network to training | False alarms on that network fall strongly | The next attack there is missed; Random Forest also gets much worse on the first network |
| Counting packets per target | Catches the UDP flood completely | 1,135 false alarms instead of 37 |
| Traffic context as extra model inputs | Both models improve on the new network | Still far behind plain counting |
| Calling a new attack "unknown" | Nothing | Only 0.2% of the new attack type was called unknown |

![Missed attacks and false alarms of the tuned detector and the original models](docs/figures/detector_errors.png)

## Limits

- That the models fail elsewhere and counting works rests mainly on **one day of one other network**. Our own detector was tested on two more, but one has a single attacker and the other only 14 minutes of test traffic.
- Our detector was designed on the same day that the live demo shows. The demo proves that the stream works, not that the detector does.
- The later improvements were designed after results on these days had been seen, so they are repairs of a known case, not proof for a new one.
- A flow is known only when it has ended. A flood of long connections is therefore seen minutes late, however fast the computer is.
- Attack flows were sampled, so accuracy and precision depend on the sample.
- All speeds belong to one laptop with four cores.

**Next steps:** more networks with a calm period, counting packets as they pass instead of when a flow ends, both detectors combined, and a run on several machines.

## Run it

You need Docker Desktop, Python on the host, about 40 GB of free disk space, and the datasets.

**1. Get the data.** Download the CSV archives from the [CICDDoS2019 page](https://www.unb.ca/cic/datasets/ddos-2019.html) (free registration) and extract them to `data/raw/01-12` and `data/raw/03-11`. For the second network, put the CSE-CIC-IDS2018 files in `data/raw_ids2018/`; the names are in [dataset.md](docs/dataset.md).

**2. Build and check.**

```
docker compose build
docker compose run --rm spark python src/check_env.py
```

**3. Prepare the data and train.**

```
docker compose run --rm spark python src/prepare_data.py
docker compose run --rm spark python src/train.py
docker compose run --rm spark python src/train.py --test-day 03-11
docker compose run --rm spark python src/paper_models.py
docker compose run --rm spark python src/train_types.py
docker compose run --rm spark python src/two_stage.py count
docker compose run --rm spark python src/two_stage_replay.py --prepare
```

**4. Start the live demo** (tested on Windows).

```
python demo.py --check
python demo.py
```

The first command names anything that is missing. The second starts all services, opens each page in the browser, and says before every step what will happen and what to look at. Expect one to four minutes until the first page is ready.

| Part | What it shows | Length |
|---|---|---|
| 1 | A trained model judges 20,000 flows: class, risk, simulated response | 2 minutes |
| 2 | Our detector finds a flood of web requests and names the senders | 10 minutes, alert after about 4 |
| `--part 3` | The same detector and a flood of few, very heavy flows | 4.5 minutes, alert after about 3 |
| `--part old` | The older rule that only counts flows; needs `src/prepare_alert.py` once | 4 minutes |

Without `--part` it shows 1, then 2. Ctrl+C stops it at any time and cleans up.

**No dataset?** The unit tests run on small made-up rows:

```
docker compose run --rm spark python -m unittest discover -s tests
```

The commands for every other experiment are in the [full log](docs/results-log.md#step-by-step).

## Repository

| Path | Contents |
|---|---|
| `demo.py` | Starts the complete live system |
| `src/prepare_data.py`, `src/prepare_ids2018.py` | Clean and sample the two datasets |
| `src/train.py`, `src/paper_models.py` | Train and test the models |
| `src/replay.py`, `src/stream_score.py`, `src/dashboard.py` | Replay, live scoring and the live page |
| `src/watch_crowd.py`, `src/live_alert.py` | Counting per target, offline and live |
| `src/respond.py` | Rules for class, risk and simulated response |
| `src/crash_test.py`, `src/speed_test.py`, `src/fast_test.py` | Crash, throughput and scorer speed tests |
| `src/search_detector.py`, `src/local_cutoff.py`, `src/watch_packets.py`, `src/context_features.py` | The improvement experiments |
| `src/two_stage.py`, `docs/detector-plan.md` | A two-stage detector for new networks, its rules, and the single test on them |
| `src/detector_parts.py`, `src/two_stage_live.py` | What its parts contribute, and the same detector live |
| `tests/` | Unit tests and a generator for made-up data |
| `docs/results-log.md` | Every experiment in detail, all commands, and a description of every script |
| `docs/results/`, `docs/figures/` | Reports written by the scripts, and charts |
| `docs/paper-coverage.md`, `docs/paper-notes.md` | What the original paper contains, and its problems |
| `docs/system-config.md` | Hardware and software versions |
| `docs/architecture.md`, `docs/tasks.md` | Design decisions, plan and finished tasks |

## References

1. J. Ahmad et al., "DDoS Attacks Detection and Prevention on Real-Time Streaming Data Using Machine Learning Methods With Kafka and Apache Spark," *IEEE Access*, vol. 14, 2026. [doi:10.1109/ACCESS.2026.3696041](https://doi.org/10.1109/ACCESS.2026.3696041)
2. I. Sharafaldin, A. H. Lashkari, S. Hakak and A. A. Ghorbani, "Developing Realistic Distributed Denial of Service (DDoS) Attack Dataset and Taxonomy," *IEEE ICCST*, 2019. [doi:10.1109/CCST.2019.8888419](https://doi.org/10.1109/CCST.2019.8888419)
3. Communications Security Establishment and Canadian Institute for Cybersecurity, [CSE-CIC-IDS2018](https://www.unb.ca/cic/datasets/ids-2018.html).
4. L. Liu, G. Engelen, T. Lynar, D. Essam and W. Joosen, "Error Prevalence in NIDS Datasets: A Case Study on CIC-IDS-2017 and CSE-CIC-IDS-2018," *IEEE CNS*, 2022. [doi:10.1109/CNS56114.2022.9947235](https://doi.org/10.1109/CNS56114.2022.9947235)
5. I. Sharafaldin, A. H. Lashkari and A. A. Ghorbani, "Toward Generating a New Intrusion Detection Dataset and Intrusion Traffic Characterization," *ICISSP*, 2018. [doi:10.5220/0006639801080116](https://doi.org/10.5220/0006639801080116)
6. D. Erhan and E. Anarım, "Boğaziçi University distributed denial of service dataset," *Data in Brief*, vol. 32, 106187, 2020. [doi:10.1016/j.dib.2020.106187](https://doi.org/10.1016/j.dib.2020.106187)
