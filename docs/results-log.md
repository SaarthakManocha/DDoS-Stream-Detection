# Full results log

Every experiment in detail, with all commands. The short version is the [project README](../README.md).

A Kafka and Spark pipeline that classifies network flows as benign or DDoS attack,
first offline and then as a live stream. Built for the sixth-semester Big Data
Analytics course at CBIT Hyderabad by Saarthak Manocha.

> **Status, 1 January 2027:** both days of the real dataset, 70.4 million flows, are
> cleaned and sampled. Three models are tested on the day they were trained on and
> on the second, unseen day. Attack recall stays high on the unseen day, but false alarms
> rise; XGBoost, the newest model, misses the fewest attacks and raises the most false alarms
> at the default cut-off. The live demo streams recorded flows from the unseen day through Kafka and scores
> them as they arrive, in the terminal and on a local live page. **On a different network the same models fail**,
> and adding a day of that network to training does not repair attack detection. Counting flows per target address, with no
> model, catches that network's large HTTP flood within 16 seconds but misses a UDP flood of few flows and very many packets entirely (one day only).
> Killed three times in a replay, the scorer loses no flow if it keeps its place in a fixed folder, and 46% if it does not.
> The per-target count now also runs live and raises its alert 22 to 24 seconds after the flood's first flow.
> The paper's own setup, 20 features and six models, is now built as well: four models score 99.5% or more
> on the unseen day, but Naive Bayes flags 70% of benign flows there and K-Means either misses 82% of the
> attacks or flags 88% of benign flows, depending on its random start.
> The same models give the same answers with and without Kafka, and on this one laptop training without Spark is faster for five of the six.
> Attack types, risk levels and a simulated response run live. They would stop 95% of this attack, which has a single source address, but the
> "unknown attack" class fails: the one new attack type is called unknown in only 0.2% of cases.
> The prepared data can be stored in Hadoop (HDFS) and trained from there. Five of the six models come out identical to
> training from local files. Logistic Regression changes slightly from run to run, and one HDFS run fell outside our rule for "the same".
> The live pipeline passes our speed rule at 4,000 flows a second on this laptop. 8,000 fails it because of one probably disturbed run of three; 16,000 is too much
> for the demo's single queue but passes with four. More threads help little.
> The complete live system starts with one command, `python demo.py`. Three starts in a row worked, one after a crash. With that, every part of the paper on our list
> ([coverage](paper-coverage.md)) is built; this state is tagged `paper-complete`.
> Phase 2 has begun. A detector chosen on the first day alone misses 25 attacks on the unseen day instead of 793, but raises 6,862 false alarms instead of 502: a trade, not an improvement (chosen on 01-12, but the ideas were formed by people who had seen 03-11).
> Setting the cut-off from the watched network's own normal traffic does not carry the models to another network: false alarms fall there, but all six then miss practically every attack; three of them did so before. On the unseen day it is a trade, and a repair on a known case.
> Counting packets as well as flows per target catches that UDP flood completely, but raises over 1,100 false alarms instead of 37, so it stays out of the live page (one day, a repair on a known case).
> A scorer whose Spark tasks write the results themselves is 1.4 times as fast with 4 threads, but only together with bigger batches, and slower with one thread. The demo keeps the old way.
> Showing two models how much traffic a flow's target gets helps them on the other network, but only a little: they stay far behind simple counting without a model (a repair on a known case).
> A detector of our own was frozen and then tested once on two more networks: it works on one (24 of 24 flood windows, 7 false alarms against 78 for counting flows) and fails on the other by one window (44 of 50, 88% instead of 90%). By the rule fixed before, it is not better than counting flows.
> Taken apart, its packet count adds nothing on those two networks; flows alone do as well. It now also runs live with exactly the offline answers, 23 seconds after the start of one flood and 130 after the start of another.
> The demo command now shows this detector, on a page that explains itself (reviewed). Its pages were redesigned on 2 January 2027; the new look waits for review.
> See the [task list](tasks.md).

## The problem

The project starts from Ahmad et al., *DDoS Attacks Detection and Prevention on
Real-Time Streaming Data Using Machine Learning Methods With Kafka and Apache Spark*
(IEEE Access, vol. 14, 2026), and takes a stricter approach to evaluation:

- **Accuracy is misleading here.** Published counts for CICDDoS2019 give about
  70 million flows, of which only about 114,000 are benign. Labelling everything
  "attack" would score about 99.8%. Models are compared with that baseline and judged
  on benign recall, false positive rate and recall for each attack type.
- **The paper's figures are not used as targets.** Its reported metrics do not match
  its own confusion matrices. See [paper notes](paper-notes.md).
- **Unseen traffic matters.** A second test trains on one capture day and tests on
  the other, which includes an attack type missing from the first.

## How it works

```mermaid
flowchart LR
    A[CICDDoS2019 CSVs] --> B[prepare_data.py<br/>clean and sample]
    B --> C[(Parquet)]
    C -.-> P[(Hadoop HDFS<br/>optional)]
    P -.-> Q[hdfs_storage.py<br/>six paper models]
    C --> D[train.py<br/>Logistic Regression,<br/>Random Forest, XGBoost]
    D --> E[(Saved pipeline)]
    D --> F[(Held-out flows)]
    F --> G[replay.py]
    G --> H{{Kafka topic: flows}}
    H --> I[stream_score.py<br/>Spark Structured Streaming]
    E --> I
    I --> J[Terminal output]
    I --> K[Live page with<br/>simulated block list]
```

It runs on one laptop: one Kafka broker and Spark in local mode, both in Docker.
It is a single-node setup, not a cluster. The demo replays recorded flows. It never
generates or sends attack traffic.

## Progress

| Stage | State |
|---|---|
| Environment: Docker, Spark, Kafka | Working |
| Dataset: 18 CSV files, about 31 GB | Downloaded, checksums passed |
| Data preparation | Done on real data: 70,427,637 flows read, 1,814,827 kept ([counts](processed_counts.csv)) |
| Logistic Regression and Random Forest | Trained and tested on real data, day 01-12 |
| Unseen-day test: train on 01-12, test on 03-11 | Done on real data |
| XGBoost, on both tests | Done on real data |
| The paper's 20 features and six models | Done on real data |
| With and without Kafka and Spark: six models on the stream, training times | Done on real data |
| Known or unknown attack, risk levels, simulated response | Runs on real data; "unknown" does not work |
| Hadoop storage (HDFS) between preprocessing and training | Runs on real data; five of six models identical, Logistic Regression varies with and without it |
| Kafka replay and live scoring | Runs on real data from a clean start |
| Live page with simulated block list | Runs on real data from a clean start |
| Test on a different network, CSE-CIC-IDS2018 | Done on real data: the models fail there |
| Adding one day of the new network to training | Done on real data: fewer false alarms, but HOIC is missed |
| Counting flows per target address over time | Done on real data: one day of three could be scored |
| Crash test: the scorer is killed three times during a replay | Done on real data |
| Live per-target alert | Done on real data: same counts and alerts as offline |
| Speed, queue length and scaling with threads | Measured on real data |
| The complete live system with one command | Works, reviewed |
| Phase 2: a better detector, chosen on 01-12 alone | Done on real data: fewer missed attacks, far more false alarms, so a trade; chosen on 01-12, but the ideas were formed by people who had seen 03-11 |
| Phase 2: cut-off set from local normal traffic | Done on real data: on the other network every model then misses practically every attack, as three of the six did before; on the unseen day a trade, and a repair on a known case |
| Phase 2: packets as well as flows per target | Done on real data: catches the missed UDP flood, but with over 1,100 false alarms instead of 37; a repair on a known case |
| Phase 2: a faster way out of the scorer | Measured on real data: 1.4 times as fast with 4 threads and bigger batches, slower with one thread |
| Phase 2: traffic per target as extra columns for the models | Done on real data: helps a little on the other network, but far behind counting without a model; a repair on a known case |
| A two-stage detector for new networks | Tested once on two new networks, reviewed: works on BOUN, fails on CIC-IDS2017 by one window; not better than counting flows by the rule fixed before |
| The two-stage detector: its parts, window length, live version | Done on real data, reviewed: packets add nothing on the two new networks; live answers equal the offline ones |
| The demo shows the two-stage detector | Works, reviewed: three starts in a row, every count equal to the offline runs |

## Same-day results (reviewed 24 December 2026)

Trained on the earliest 70% of each attack type on day 01-12 and tested on the latest 30%:
330,030 attack and 17,059 benign flows. Ports, IP addresses and
timestamps are not used; flow duration and packet timing are. Seed 42.

| Model | Benign recall | False positive rate | Attack recall | WebDDoS recall (132 flows) |
|---|---|---|---|---|
| Always attack | 0.0000 | 1.0000 | 1.0000 | 1.0000 |
| One rule: smallest packet over 56.5 bytes | 0.9798 | 0.0202 | 0.8165 | 0.0000 |
| Logistic Regression | 0.9988 | 0.0012 | 0.9976 | 0.0000 |
| Random Forest | 0.9999 | 0.0001 | 0.9996 | 0.7348 |
| XGBoost | 0.9998 | 0.0002 | 0.9998 | 1.0000 |

**Read these with care.** The single rule already catches at least 98% of nine of the twelve
attack types, so the high scores mostly show that these attacks are easy to tell apart in this
dataset. It catches no Syn or UDPLag flows, but those are simple too: against benign flows
alone, two thresholds (ACK flag set, initial TCP window at most 7016) catch 0.9991 of Syn with no
false alarms, and a depth-2 tree catches 0.997 of UDPLag at a false positive rate of 0.081. The Syn
window is likely a fingerprint of the attack tool, not of SYN floods in general. WebDDoS can be
separated as well (depth-3 tree: recall 1.00, false positive rate 0.009); Logistic Regression
and Random Forest neglect it because it is so rare. XGBoost catches all 132, which is too few to promise the same
elsewhere. 75% of the test attack
flows also repeat a training flow exactly. Without them, overall scores barely change, but
Logistic Regression recall falls from 0.986 to 0.926 on DNS and from 0.999 to 0.964 on Syn. Training and testing share a day and attack types, so this is not evidence that
the models detect new attacks. The unseen-day test below is a stricter check. Full reports:
[without ports](results/01-12.json), [with ports](results/01-12_ports.json),
[explanation](results/01-12_explained.json),
[per attack](results/01-12_explained_attacks.json).

## Unseen-day results (reviewed 24 December 2026)

Trained on all of 01-12 and tested on all of 03-11: 600,909 attack and 56,965 benign flows.
The settings and the rules for this test were fixed before the scores were seen. Seed 42.

| Model | Benign recall | False positive rate | Attack recall | Portmap recall (99,599 flows) |
|---|---|---|---|---|
| Always attack | 0.0000 | 1.0000 | 1.0000 | 1.0000 |
| One rule: smallest packet over 211.5 bytes | 0.9972 | 0.0028 | 0.8012 | 0.9031 |
| Logistic Regression | 0.9935 | 0.0065 | 0.9994 | 0.9989 |
| Random Forest | 0.9848 | 0.0152 | 0.9978 | 0.9984 |
| XGBoost | 0.9794 | 0.0206 | 0.9999 | 0.9999 |

- **False alarms rise on the new day**, for Random Forest from 1 benign flow in 17,059 to 866 in
  56,965. It beat Logistic Regression on the same day and is worse than it here.
- **At the default cut-off, XGBoost trades false alarms for recall.** It misses 66 attacks, against 351 for Logistic
  Regression and 1,351 for Random Forest. It also wrongly flags 1,174 benign flows, about 1 in 49, against 368 and
  866. It uses library defaults, seed 42 and the same features and class weights; nothing was tuned.
- **What the false alarms look like:** 785 of the 866 are TCP. The median one has 2 packets, lasts 3
  microseconds and has no reply. Their median score is 0.61, close to the 0.5 threshold. The six most
  common shapes (349 alarms) never occur in day 1's benign traffic. New shapes are only part of the
  answer: 93% of the false alarms have one, but so do 53% of the benign flows it got right.
- **At equal false positive rates the ranking changes.** Attacks missed by each model, of 600,909:

  | False positive rate of at most | Logistic Regression | Random Forest | XGBoost |
  |---|---|---|---|
  | 0.0010 | 1,868 | 100,601 | 8,903 |
  | 0.0065 | 351 | 11,792 | 270 |
  | 0.0206 | 286 | 1,047 | 66 |

  XGBoost is slightly better at Logistic
  Regression's own rate, and Random Forest is worst throughout. **This is a diagnosis, not an achievable score:** the
  cut-offs were read off this same day. They do not carry over either: to keep XGBoost at 0.0065, the cut-off is 0.0014
  on the same-day test and 0.9539 here ([report](results/cutoffs.json)). Do not rank the models by the top row, it is fragile: trained again without one
  duplicate column, Logistic Regression misses 33,985 there, Random Forest 42,506 and XGBoost still 8,903.
- **Portmap is the only attack type not seen in training.** All three models catch it, but so does the
  one packet-size rule, nine times in ten. It is weak evidence of detecting new kinds of attack.
- **UDPLag is the weakest type:** 0.94 (Logistic Regression), 0.92 (Random Forest) and 0.995
  (XGBoost) of 1,873 flows.
  It is different traffic on each day: 87% TCP on 01-12, 91% UDP on 03-11.
- **69% of the test attack flows repeat a training flow exactly**, even across days.
- **Without the TCP window and minimum segment size columns**, attack recall is 0.9989 (Logistic
  Regression) and 0.9950 (Random Forest), with false positive rates of 0.0092 and 0.0106. The scores do
  not rest on those three columns alone; other tool fingerprints may remain.
- **One IP address gives the attack away.** In the prepared sample every attack flow on both days has
  172.16.0.5 at one end, and no benign flow does. The models never see addresses; with them, one lookup
  would score perfectly, so any published score that includes them deserves suspicion. It also means the
  attack in these records comes from one address and is not distributed. Benign flows are complete here,
  attack flows are sampled ([counts](results/attack_addresses.json)).
- **Limits:** this is a new day in the same dataset, not a new network (tested below). DNS, NTP, SNMP, SSDP, TFTP and
  WebDDoS do not occur on 03-11, so the WebDDoS weakness is not tested here.

Full reports: [unseen day](results/01-12_to_03-11.json),
[without those columns](results/01-12_to_03-11_no_fingerprints.json),
[false alarms](results/01-12_to_03-11_false_alarms.json).

## The paper's own experiment: 20 features, six models (reviewed 25 December 2026)

The paper's setup on our data: exactly the 20 features of its Table 3, Destination Port included, and its six models. Missing values become
the training median, then every column is scaled to mean 0 and deviation 1, learned from training rows only. Seed 42, nothing tuned. The rules and the code were
fixed before the run. Values in percent.

**Same day:** trained on the first 70% of 01-12, tested on the rest (330,030 attack and 17,059 benign flows).

| Model | Accuracy | Balanced accuracy | Precision | Recall | Specificity | F1 | False alarms | Missed attacks | False alarms without the port |
|---|---|---|---|---|---|---|---|---|---|
| Always attack | 95.09 | 50.00 | 95.09 | 100.00 | 0.00 | 97.48 | 17,059 | 0 | 17,059 |
| XGBoost | 99.74 | 98.16 | 99.81 | 99.92 | 96.40 | 99.86 | 614 | 280 | 4 |
| Random Forest | 99.81 | 99.53 | 99.96 | 99.85 | 99.21 | 99.90 | 135 | 508 | 2 |
| SVM (linear) | 99.58 | 99.32 | 99.95 | 99.61 | 99.03 | 99.78 | 166 | 1,282 | 474 |
| K-Means | 95.57 | 55.45 | 95.60 | 99.94 | 10.96 | 97.72 | 15,189 | 197 | 15,189 |
| Naive Bayes | 97.29 | 84.34 | 98.45 | 98.70 | 69.97 | 98.58 | 5,122 | 4,293 | 11,473 |
| Logistic Regression | 99.35 | 99.21 | 99.95 | 99.37 | 99.05 | 99.66 | 162 | 2,082 | 451 |

**Unseen day:** trained on 01-12, tested on 03-11 (600,909 attack and 56,965 benign flows).

| Model | Accuracy | Balanced accuracy | Precision | Recall | Specificity | F1 | False alarms | Missed attacks | False alarms without the port |
|---|---|---|---|---|---|---|---|---|---|
| Always attack | 91.34 | 50.00 | 91.34 | 100.00 | 0.00 | 95.47 | 56,965 | 0 | 56,965 |
| XGBoost | 99.55 | 97.66 | 99.56 | 99.94 | 95.39 | 99.75 | 2,627 | 351 | 554 |
| Random Forest | 99.52 | 98.15 | 99.67 | 99.81 | 96.48 | 99.74 | 2,003 | 1,159 | 3,729 |
| SVM (linear) | 99.64 | 99.41 | 99.92 | 99.69 | 99.13 | 99.80 | 496 | 1,889 | 1,455 |
| K-Means | 25.33 | 59.10 | 99.97 | 18.26 | 99.94 | 30.88 | 33 | 491,189 | 32 |
| Naive Bayes | 92.22 | 64.06 | 93.67 | 98.12 | 30.00 | 95.84 | 39,875 | 11,308 | 41,083 |
| Logistic Regression | 99.80 | 99.49 | 99.92 | 99.87 | 99.12 | 99.89 | 500 | 796 | 1,270 |

**Reported by the paper, other data sample, not directly comparable** (its Table 4 as printed; the percentages do not follow from its own counts):

| Model | Accuracy | Precision | Recall | Specificity | F1 |
|---|---|---|---|---|---|
| XGBoost | 95.2 | 89.0 | 95.2 | 96.0 | 88.7 |
| Random Forest | 93.2 | 89.4 | 91.2 | 95.3 | 87.1 |
| SVM | 91.2 | 91.0 | 91.0 | 95.0 | 85.0 |
| K-Means | 84.6 | 88.0 | 81.6 | 89.4 | 80.1 |
| Naive Bayes | 76.9 | 76.0 | 73.1 | 85.2 | 67.9 |
| Logistic Regression | 74.1 | 75.0 | 84.6 | 87.1 | 70.4 |

- **Accuracy hides the failures.** Calling everything an attack already scores 95.09 and 91.34. Naive Bayes reaches 92.22 on the unseen day while
  flagging 70% of the benign flows.
- **The paper's ranking does not repeat.** It puts XGBoost first and Logistic Regression last. Here, on the unseen day, Logistic Regression has the best accuracy and balanced
  accuracy, closely followed by the linear SVM. XGBoost still misses the fewest attacks (351).
- **K-Means with seed 42 finds at most one kind of attack.** On the same day its clusters barely separate the classes: nearly everything is in one, which counts as
  attack by a weighted share of 50.99%. Trained on all of 01-12 it isolates a nearly pure attack group (302,593 attacks, 28 benign), but on 03-11 that is
  almost only LDAP, and it misses 82% of the attacks. **Added after the review:** this is the result of one random start. With other seeds the same
  model scores 90.72 or 91.34 instead of 25.33, at or below "always attack" ([below](#with-and-without-kafka-and-spark)).
- **The port does not simply give the attack away; for XGBoost it causes false alarms:** 614 instead of 4 on the same day. 610 of them are on ports
  from 49152 up, and all 610 on a port that no benign training flow used. That holds for 77% of the benign test flows in that range (2,148 of 2,795), so chance
  does not explain it: the model most likely learned port numbers. On the unseen day it raises 2,627 instead of 554 false alarms, but misses 351
  instead of 730 attacks. SVM and Logistic Regression raise fewer false alarms with the port on both days, Random Forest only on the unseen day
  ([diagnosis](results/paper_models_port.json), made after the scores were seen).
- **Fewer features cost something, but not everywhere.** Unseen day, both without the port, false alarms / missed attacks:

  | Model | All usable columns (tables above) | The paper's features without the port (19) |
  |---|---|---|
  | Logistic Regression | 368 / 351 | 1,270 / 1,038 |
  | Random Forest | 866 / 1,351 | 3,729 / 1,527 |
  | XGBoost | 1,174 / 66 | 554 / 730 |

  Logistic Regression and Random Forest get worse on both counts. XGBoost halves its false alarms and misses eleven times as many attacks. The input is now also
  scaled, so the feature list is not the only difference.
- **WebDDoS stays weak** (132 test flows): recall 89% for XGBoost, 46% for Random Forest, under 1% for SVM and Logistic Regression.
- **Limits:** attacks were downsampled, so accuracy, precision and F1 depend on the sample. SVM and Logistic Regression stopped at the fixed limit of 100 steps before they
  had fully settled. One seed. The SVM is linear; the paper does not say which kind it used.

![Metrics of the six models](figures/fig5_metrics.png)

![Confusion matrices, unseen day](figures/fig4_confusion_unseen_day.png)

Full tables, also without the port and per attack type: [comparison](paper-comparison.md). Same-day matrices:
[figure](figures/fig4_confusion_same_day.png). Report: [six models](results/paper_models.json). Machine and versions: [system configuration](system-config.md).

## With and without Kafka and Spark

Run and reviewed on 25 December 2026. The paper says that accuracy rises by 1 to 7 points with Kafka and Spark, and that Spark shortens training, but not how
either was compared. Here both sides use the same rows, scaled features and class weights, and the closest settings. Rules and code were committed first; nothing was tuned.

**Accuracy: Kafka and streaming change nothing.** 20,000 flows of the unseen day (seed 42; 18,231 attacks, 1,769 benign) went through Kafka at 200 a second, once for each saved
model. All arrived, none twice, and all 120,000 predictions equal those made in one batch. "Without" is scikit-learn, or XGBoost alone.

| Model | Without Kafka and Spark | With both | Delay, median / largest | The paper: without, with |
|---|---|---|---|---|
| Always attack | 91.16 | 91.16 | | |
| XGBoost | 99.43 | 99.56 | 0.78 / 3.45 s | 92, 95 |
| Random Forest | 99.56 | 99.49 | 0.74 / 1.88 s | 89, 94 |
| SVM (linear) | 99.54 | 99.64 | 0.68 / 1.63 s | 92, 93 |
| K-Means | 90.61 | 25.36 | 0.69 / 1.88 s | 78, 85 |
| Naive Bayes | 92.16 | 92.16 | 0.68 / 1.69 s | not given |
| Logistic Regression | 99.82 | 99.82 | 0.68 / 1.64 s | not given |

Accuracy in percent. The paper's figures are as reported, on other data, and not directly comparable.

- **Five models differ by at most 0.13 points, in both directions.** The streaming is not the cause, since it changes no
  prediction. Differences of this size also appear without changing library: training again in Spark with the same seed, settings and rows moved the SVM from 99.64 to 99.73 on
  the whole day. The order of the rows is the likely cause there, not tested.
- **K-Means differs by chance.** Ten seeds on each side, a check made after seeing this, give the same two answers on both sides: 25.33 or 90.72 on
  the whole day (Spark once reached a third, 91.34). The seed decides, not Spark. None of them is useful: "always attack" scores 91.34 there. A single K-Means figure, ours or
  the paper's, says little without the seed.

**Training time: Spark is slower here, except for the SVM.** Median of 3 runs in seconds, all 8 threads allowed, only one side running at a time:

| Model | 10%: Spark | 10%: without | 50%: Spark | 50%: without | 100%: Spark | 100%: without |
|---|---|---|---|---|---|---|
| XGBoost | 4.88 | 1.00 | 8.32 | 3.50 | 11.74 | 3.68 |
| Random Forest | 6.81 | 1.44 | 24.99 | 8.63 | 45.66 | 16.37 |
| SVM (linear) | 11.61 | 2.11 | 11.93 | 15.54 | 16.62 | 38.91 |
| K-Means | 1.46 | 0.17 | 2.71 | 0.32 | 5.59 | 0.59 |
| Naive Bayes | 0.40 | 0.05 | 0.58 | 0.21 | 0.77 | 0.50 |
| Logistic Regression | 4.84 | 0.96 | 6.65 | 2.92 | 8.96 | 6.34 |

- **1.16 million rows fit in the memory of one laptop.** Spark then pays for dividing the work without gaining any machines. This says nothing about a cluster or about
  data that does not fit in memory; neither was tested.
- **The ratio falls between 10% and 100% of the rows, but not for every model and not steadily:** Logistic Regression goes from 5.0 times slower to 1.4, Naive Bayes from 7.8 to 1.5,
  Random Forest from 4.7 to 2.8. XGBoost goes 4.9, 2.4, 3.2, and K-Means does not fall (8.4 to 9.5). In seconds Random Forest's gap grows, from 5 to 29. This does not show that Spark would overtake.
- **The SVM is not a clean win for Spark.** scikit-learn's version uses another method, and one thread only. Neither side had finished after 100 steps.
- **Reading the rows** takes 2.60 s with Spark and 0.20 s without, at 100%. Spark's first fit of each model is slower and is not counted.
- **Limits:** times vary: one XGBoost run without Spark took 10.05 s instead of about 1 s. One training seed, one laptop, one stream run per model. XGBoost uses one thread in Spark as
  set up for the six-model experiment (17.39 s); the table gives it all 8.

All runs, errors and settings: [tables](with-without.md). Reports: [stream](results/stream_vs_batch.json),
[training times](results/training_times.json), [K-Means starts](results/k_means_starts.json).

## Risk levels and simulated response (reviewed 26 December 2026)

The paper sorts traffic into normal, known and unknown attacks, gives each a low, medium or high risk, and responds. It gives no numbers, so the
[rules](../src/respond.py) are ours, fixed before the run. Random Forest from the paper's experiment detects attacks; a second Random Forest names the type. If it is not
sure enough (its best probability is under 0.481, a cut-off set on day 01-12 only), the attack counts as unknown. Nothing is really limited or blocked.

**"Unknown" does not work.** Portmap is the only attack type that is new on day 03-11, so it should be called unknown. It almost never is:

| True type on 03-11 | Flows | Flagged as attack | Called unknown, of the flagged | Given the right name, of all |
|---|---|---|---|---|
| **Portmap (new)** | 99,599 | 99,461 | **0.2%** | not possible |
| NetBIOS | 99,699 | 99,693 | 0.1% | 99.7% |
| MSSQL | 99,942 | 99,927 | 1.6% | 95.4% |
| LDAP | 99,837 | 99,824 | 5.5% | 76.3% |
| UDP | 99,855 | 99,854 | 22.1% | 69.6% |
| SYN | 100,104 | 99,231 | 35.3% | 0.2% |
| UDP-lag | 1,873 | 1,760 | 66.9% | 0.1% |
| Benign (false alarms) | 56,965 | 2,003 | 2.7% | – |

- Portmap is named NetBIOS in 98,707 of 99,461 cases, almost always above the cut-off: by the 20 features it looks like NetBIOS.
- A low probability means that the trees disagree between types they know. It does not mean "never seen before". On day 01-12 the types called unknown most often, after the tiny WebDDoS, are those
  confused with each other: UDP 23%, SSDP 21%, DNS 14%, SNMP 13%. SYN is another case: 0.1% on 01-12 but 35% on 03-11, so its flows look different on the second day.
- The known types SYN, UDP and UDP-lag are called unknown far more often than the new one. Names are weak even on the later 30% of day 01-12: 68.7% are right.
- The cut-off was not changed afterwards.

**The response stops most of this attack, but this attack is easy to stop: it has one source.** Every one of the 600,909 attack flows of 03-11 in our sample has the address 172.16.0.5 at one end.
A real attack from thousands of addresses would need thousands of blocks. Live replay of 20,000 flows at 200 a second:

| | If decisions were immediate | With the real scoring delay |
|---|---|---|
| Time from the first attack flow to the block | 0.17 s, 4 flows | **3.15 s, 514 flows** |
| Attack flows stopped, of 18,231 | 99.8% | **95.1%** |
| Benign flows wrongly stopped, of all 1,769 | 2.5% | **1.9%** |
| Benign flows wrongly stopped, of the 399 from unprotected sources | 11.0% | **8.3%** (33 flows) |
| Benign flows wrongly stopped if no network were protected | 14.9% | 13.4% |

- Read the right-hand column: a flow sent before the decision exists cannot be stopped. The block ends after 60 seconds and has to be decided again, which lets flows through a second time.
- All these figures belong to one run at this speed. The replay squeezes 8 hours into 100 seconds, so one block of 60 seconds covers more than half of it. At another speed the times and the shares change.
- The live page counts decisions as immediate, so it shows the left-hand column.
- The first block was set off by a Portmap flow that was called unknown, one of only 8 in this replay. The first flows of the attack look different from the rest. Without that flow, the rule of ten flagged flows would have blocked a fraction of a second later.
- The victim's network, 192.168.50.0/24, is never limited or blocked. 26 attack flows in the replay are recorded from the victim's side, so they can never be stopped. Without this protection the rules would also have blocked the victim itself, which is what the attacker wants. 77% of the benign flows start there too, which hides most
  wrong responses: outside it, the rules limit 42 innocent sources, because one false alarm is enough for a rate limit.
- All 03-11 flows in one batch, on their recorded times: 598,737 of 600,909 attack flows are high risk, 1,013 medium, 975 low, 184 none. Of 56,965 benign flows, 72 are high, 1,931 medium and 751 low.
- Class, risk and action were the same live and offline for all 20,000 flows. The median delay was 1.53 s, against 0.7 to 0.8 s with one model. Likely cause, not tested: two forests now run on each flow.
- The rules forget everything when the scorer restarts.

Reports: [type model and cut-off](results/attack_types.json), [all of 03-11](results/risk_levels.json), [live replay](results/response_live.json).

## Hadoop storage (reviewed 27 December 2026)

The paper's Fig. 3 shows Hadoop between preprocessing and training; its text never mentions it. Here it is one name node and one data node (Hadoop 3.3.6) on the
same laptop, with one copy of each block. That shows the step works. It gives none of what Hadoop is for: no second copy, no second machine.

The prepared files were copied to HDFS unchanged: 268 files, 128 MB, all SHA-256 checksums equal. Then the six models were trained on day 01-12 and tested on 03-11, twice from local
files and twice from HDFS (seed 42). False alarms / missed attacks:

| Model | Local 1 | HDFS 1 | HDFS 2 | Local 2 |
|---|---|---|---|---|
| XGBoost | 2,627 / 351 | same | same | same |
| Random Forest | 2,003 / 1,159 | same | same | same |
| SVM | 496 / 1,889 | same | same | same |
| K-Means | 33 / 491,189 | same | same | same |
| Naive Bayes | 39,875 / 11,308 | same | same | same |
| **Logistic Regression** | 503 / 788 | **500 / 796** | 503 / 788 | 503 / 788 |

- "Same" means the same as Local 1 for every one of the 657,874 test flows, not only equal totals.
- **Logistic Regression misses the rule fixed before the run**, that HDFS results must lie between the two local ones. The two local runs happened to agree, so any difference at all fails.
  13 flows differ in the first HDFS run, none in the second.
- HDFS is very unlikely to be the cause. Local files alone produce both results: 503 / 788 here with eight threads, and 500 / 796 with one thread and in the paper's experiment earlier. With one thread, one run
  from each side, local and HDFS agree on every flow. Six more runs from local files only, with eight threads (28 December 2026, [report](results/repeat_check_paper.json)), gave
  500 / 796 three times and 503 / 788 three times: the same two results, without Hadoop. Likely cause: eight threads finish in another order each time, and sums of decimals depend on the order.
- Both sides read the same rows in the same order; this was checked, not assumed. The other five models also repeat the counts of the paper's experiment exactly.
- After a restart of HDFS, the six earlier models were loaded from it and gave the same answers as before for all 20,000 flows of the stream test.

**HDFS is slower here, as expected.** Reading the training day (1,156,953 rows) into memory, median of 3 rounds:

| From | Seconds |
|---|---|
| A plain folder on the container's own disk | 0.76 |
| HDFS | 1.37 |
| The project folder, a Windows folder seen from Linux | 6.33 |

HDFS beats the project folder only because Docker reads Windows folders slowly; that is no gain from Hadoop. All of it is on one disk and the files were already in memory, so this is
not disk speed. Our largest file is 4.8 MB and an HDFS block 128 MB, so no file is ever split. Hadoop is made for files far larger than ours.

Report: [HDFS](results/hdfs_storage.json).

## Speed, queue length and threads (reviewed 28 December 2026)

How many flows a second can the live pipeline score? The Random Forest of the paper's experiment scores recorded 03-11 flows from Kafka, live page off, everything on one laptop with 4 real
cores. The demo's setup has one topic partition, so Spark scores in one task, whatever the number of threads. A rate passes only if in all 3 runs the sender reached
95% of it, the waiting flows did not grow, and 95 of 100 flows were scored within 5 s. Each run lasts 2 minutes, the first 30 s are left out.

| Flows a second | Runs passed | Half scored within | 95 of 100 within | 95 of 100 within, worst run |
|---|---|---|---|---|
| 100 | 3 of 3 | 0.72 s | 1.17 s | 1.18 s |
| 250 | 3 of 3 | 0.72 s | 1.18 s | 1.20 s |
| 500 | 3 of 3 | 0.74 s | 1.19 s | 1.25 s |
| 1,000 | 3 of 3 | 0.76 s | 1.21 s | 1.22 s |
| 2,000 | 3 of 3 | 0.80 s | 1.25 s | 1.25 s |
| **4,000** | **3 of 3** | 0.87 s | 1.32 s | 1.35 s |
| **8,000** | **2 of 3, fails** | 1.05 s | 1.58 s | **5.56 s** |

(Middle of the 3 runs, except in the last column.)

![Delay at each rate](figures/speed_delay.png)

- **By the rule the answer is 4,000.** The failed run at 8,000 was uneven throughout, and one stretch of about 30 seconds pushed it over the limit. During it Windows logged an app change and a Chrome process started. The laptop was
  probably disturbed, but that is not proven, so the verdict stays.
- **Extra runs, added after seeing this and labelled as such:** 8,000 repeated passes 3 of 3 (95 of 100 within 1.48 s). 16,000 passes 1 of 3 in the demo's setup; in the other two the queue grows and
  95 of 100 flows take up to 11.3 s. With 4 partitions and 4 threads, and with 8 and 8, 16,000 passes 3 of 3 each.
- **Spark is the limit, not the sender or Kafka.** In every run the sender kept the wanted rate and Kafka stored it. Sending as fast as possible reached at least 109,000 flows a second.
- 51 runs, 36.3 million flows sent: none lost, none scored twice, and no prediction differs from the batch.

**More threads help little.** 200,000 flows already wait in Kafka; how fast are they scored? Batches of 20,000, the first one left out, as many partitions as threads:

| Threads | Flows a second, 3 runs | Middle | Against 1 thread |
|---|---|---|---|
| 1 | 14,946 / 14,480 / 14,489 | 14,489 | 1 |
| 4 | 15,544 / 18,296 / 18,083 | 18,083 | 1.25 |
| 8 | 16,141 / 17,394 / 16,346 | 16,346 | 1.13 |

![Scaling with threads](figures/speed_threads.png)

- Only part of the work can be shared. With one thread a batch takes about 1.36 s, of which 0.85 s are Spark's scoring tasks. The rest (planning the batch, handing the results to one Python process) does not shrink:
  0.51 s with 1 thread, 0.57 s with 4, 0.60 s with 8. As a rough upper estimate, even endless threads could not make this scorer more than 2.6 times as fast.
- The tasks do not speed up fully either: the same work costs twice the processor time with 4 threads (1.5 s against 0.7 s a batch) and 2.0 s with 8. The cause was not examined.
- These are averages over 9 uneven batches, not top speeds: the first counted batches are slow, the middle ones faster, the last one slower again, in all nine runs. All thread counts scored the same flows, so the
  comparison stands.
- The planned thread test at the lowest failing rate, 8,000, passed 9 of 9 runs, also with one thread. It overloaded nothing, so it shows no scaling.

**The paper's Eq. 3, Little's law, holds:** flows in the system = arrival rate x time in the system. The left side was counted from Kafka once a second, the right side comes from the
send and score times of single flows. In the 39 runs that passed, counted / calculated lies between 0.93 and 1.06. At 4,000 a second about 3,600 flows are in the system.

These are speeds of one laptop, one broker and one model. The paper speaks of high throughput but gives no measured rate. A real network would also need a program that turns packets into flows, which is not measured here.
The time a flow itself lasts is not in the delay either.

Report: [speed test](results/speed_test.json).

## A better detector? (phase 2, reviewed 28 December 2026)

**No, a trade, and a poor one.** The detector we chose misses far fewer attacks on the unseen day than the paper's best model, Logistic Regression, but raises about 14 times as many false
alarms. By the rule we fixed before the first run, that is a trade and not an improvement. Chosen on 01-12, but the ideas were formed by people who had seen 03-11.

Trained on all of 01-12, tested on all of 03-11 (600,909 attack, 56,965 benign flows). Median of 5 seeds (42 to 46), lowest and highest in brackets. A seed shuffles the training rows, so the
ranges show randomness and row order, not other data.

| Model | False alarms | Missed attacks | Balanced accuracy |
|---|---|---|---|
| **New: XGBoost, 60 columns, tuned cut-off** | 6,862 (6,225 to 7,582) | 25 (10 to 26) | 0.9398 |
| Logistic Regression | 502 (497 to 505) | 793 (694 to 795) | 0.9949 |
| SVM | 496 (495 to 499) | 1,889 (1,108 to 2,129) | 0.9941 |
| Random Forest | 2,196 (2,006 to 2,362) | 740 (443 to 879) | 0.9800 |
| XGBoost, the paper's 20 columns | 2,608 (2,416 to 3,201) | 331 (264 to 458) | 0.9767 |
| Naive Bayes | 39,875 (all the same) | 11,308 (all the same) | 0.6406 |
| K-Means | 33 (33 to 50,375) | 491,189 (10,674 to 491,189) | 0.5910 |

![False alarms against missed attacks](figures/detector_errors.png)

- **How it was chosen.** 224 candidates were compared on 01-12 alone: five sets of columns, settings of Logistic Regression, Random Forest and XGBoost, two combinations and two cut-offs. Each was tested on
  attack types left out of its training, on a 20% sample. The winner and the [full table](results/detector_search.csv) were committed before 03-11 was opened for this task.
- **The winner is not a new kind of model.** It is XGBoost at its usual size on all usable columns without ports, close to the XGBoost under "Unseen-day results". New is the cut-off, set for 0.5% false
  alarms on benign flows of 01-12 that were kept out of training.
- **Why it fails: the cut-off does not carry over.** On the same day the same procedure gives 57 false alarms in 17,059 benign flows (0.3%), on 03-11 12%. Benign flows of 01-12 are so easy to
  tell apart that the search picks a very low cut-off: with seed 42 a flow counts as an attack from a probability of 0.006. The check copied a new attack type, but not a new day of *benign* traffic. 98% of the false alarms are TCP (seed 42).
- **Diagnosis only, read off 03-11 (seed 42):** at 0.5 the same model gives 1,216 false alarms and 54 missed, still a trade. At 0.979 it would give 277 and 355, better than Logistic Regression in both. So
  the model ranks flows well, but nothing on 01-12 tells us that cut-off.
- **The search did not predict the ranking on 03-11.** The paper's Logistic Regression setup, best there, is only number 184 of 224, and number 173 if WebDDoS (132 test flows, not present on 03-11) is taken out of the
  score. So WebDDoS does not explain it. That setup misses WebDDoS even when it was trained on it: recall 0.0 on the same day.
- **WebDDoS did decide the winner.** Without it, "attack only if both models say so" leads the 224 candidates. But its Logistic Regression was picked with WebDDoS in the score; a search without WebDDoS would have
  built another combination. It was not tested on 03-11.
- **Recall per attack type on 03-11:** Syn 0.9998, all others 1.0000 to four digits, Portmap (new on that day) and UDPLag included. Logistic Regression: Syn 0.9949, UDPLag 0.9434, the others 0.9988 or more.
- **Same day** (01-12, 70/30 by time): 57 false alarms and 1 missed attack, against 162 and 2,082 for Logistic Regression. Not independent: the search used a sample of the same flows.
- **Other network, 20-02, unchanged:** fails as before. 50,323 of 100,000 attack flows missed and 125,134 to 155,906 false alarms in 500,000 benign flows, 1.9 to 2.3 times the 66,458 of the earlier XGBoost.
- **Cost:** training without Spark takes 12.5 s, against 9.8 s for the paper's XGBoost and 6.5 s for Logistic Regression. As a Spark pipeline it scores about 101,000 flows a second in one batch, against 210,000 and 819,000 (medians of 3).
- **Spark pipeline:** the same trees were moved to Spark, not trained again. All 657,874 flows of 03-11 get the same answer and score as in the search version.

The live demo keeps the paper's Random Forest. Reports: [search](results/detector_search.json), [final test](results/detector_final.json).

## Setting the cut-off from local normal traffic (phase 2, reviewed 28 December 2026)

**It fails on the other network and is a trade on the unseen day.** The idea: watch a network's normal traffic for a while, keep the trained model, and set only the cut-off so that at most 0.5% of those
flows are flagged. Nothing is trained again. The models are the ones of the section above, 5 seeds each; every count of theirs that had been reported was reproduced exactly first.

**20-02, the other network, the harder test.** The cut-off comes from the 103,937 prepared flows of the calm period before the attack (08:28 to 10:13). No labels are needed, except to know when that period ends.
Tested on the rest: 396,063 benign and 100,000 attack flows. Medians of 5 seeds, lowest and highest in brackets.

| Model | False alarms, old cut-off | Missed, old | False alarms, new cut-off | Missed, new | Balanced accuracy, old and new |
|---|---|---|---|---|---|
| Winner of the search (XGBoost, 60 columns) | 108,708 (98,684 to 122,641) | 50,323 (all the same) | 873 (154 to 1,318) | 100,000 (99,999 to 100,000) | 0.6111, 0.4989 |
| Logistic Regression | 51,149 (50,881 to 51,157) | 99,999 (all the same) | 2,951 (2,937 to 4,792) | 100,000 (all the same) | 0.4354, 0.4963 |
| SVM | 51,982 (51,765 to 52,103) | 99,999 (99,999 to 100,000) | 5,320 (3,136 to 5,730) | 100,000 (all the same) | 0.4344, 0.4933 |
| Random Forest | 68,819 (64,440 to 82,564) | 55,338 (54,727 to 65,848) | 761 (486 to 1,534) | 100,000 (all the same) | 0.6284, 0.4990 |
| XGBoost, the paper's 20 columns | 67,328 (65,762 to 69,651) | 53,865 (53,864 to 59,883) | 972 (388 to 1,201) | 100,000 (99,999 to 100,000) | 0.6440, 0.4988 |
| Naive Bayes | 172,960 (172,960 to 172,969) | 99,905 (all the same) | 2,450 (all the same) | 100,000 (all the same) | 0.2821, 0.4969 |

- **Most false alarms go away, and so does what detection there was.** Only the three tree models had any to lose: Logistic Regression, SVM and Naive Bayes missed 99.9% or more with their old cut-off already.
  A balanced accuracy of 0.5 is guessing; with the new cut-off no model beats it. Some normal flows of that network look more like an attack to the models than the attack itself does. So with
  this cut-off nothing is caught, and a lower cut-off catches about half of the attack at best in our runs. The earlier statement "the model ranks flows well" holds for 03-11, not here.
- **By our rule:** against the paper's best model with its old cut-off (XGBoost) a trade, against the best with the new one (Random Forest) not better. "Best" is the highest median balanced accuracy, picked for each day and cut-off.

**03-11, the unseen day: a repair on a known case.** The idea comes from a diagnosis that had read 03-11. The cut-off comes from the earliest 10% of the benign flows (5,696, 09:18 to 10:08). Attacks run at the
same time, so somebody has to know which flows are normal. 181,104 attack flows of those 50 minutes are left out: **all of Portmap, the only attack type not seen in training,** and 81,505 of NetBIOS. So
these counts do not compare with the section above. Tested on 51,269 benign and 419,805 attack flows, for both cut-offs.

| Model | False alarms, old cut-off | Missed, old | False alarms, new cut-off | Missed, new | Balanced accuracy, old and new |
|---|---|---|---|---|---|
| Winner of the search | 6,484 (5,899 to 7,171) | 19 (6 to 21) | 585 (528 to 635) | 88 (80 to 108) | 0.9368, 0.9942 |
| Logistic Regression | 467 (462 to 470) | 661 (564 to 664) | 353 (all the same) | 1,476 (1,079 to 1,697) | 0.9947, 0.9948 |
| SVM | 464 (463 to 467) | 1,734 (973 to 1,994) | 427 (421 to 430) | 2,212 (1,627 to 2,805) | 0.9934, 0.9932 |
| Random Forest | 2,010 (1,839 to 2,187) | 612 (397 to 755) | 215 (93 to 315) | 28,721 (21,813 to 61,828) | 0.9795, 0.9627 |
| XGBoost, the paper's 20 columns | 2,412 (2,194 to 2,908) | 289 (225 to 420) | 775 (627 to 821) | 2,201 (1,245 to 3,318) | 0.9760, 0.9899 |
| Naive Bayes | 35,943 (all the same) | 11,166 (all the same) | 160 (all the same) | 96,835 (96,835 to 96,842) | 0.6362, 0.8831 |

![Old and new cut-off](figures/local_cutoff.png)

- **By our rule a trade** against Logistic Regression, the paper's best with either cut-off. It is a far better trade than before: against its old cut-off 118 more false alarms and 573 fewer missed attacks. Balanced
  accuracy still puts Logistic Regression a hair ahead (0.9947 and 0.9948 against 0.9942).
- **It is no cure for every model.** With the new cut-off every one of the six gives fewer false alarms and misses more attacks than before. Random Forest goes from 612 missed to 28,721.
- **The new cut-off is often stricter than asked.** Flows with equal scores are flagged together or not at all, and tree models give many equal scores. Flagged in the calibration set instead of 0.5%: on 03-11 Random Forest 0.00 to 0.19%,
  XGBoost 0.25 to 0.44%, Naive Bayes 0.26%; on 20-02 the winner 0.03 to 0.30%, XGBoost 0.08 to 0.48%, Random Forest 0.21 to 0.49%. The others come to 0.46% or more.
  So part of what Random Forest loses may be this, not the idea. No other rate was tried, as the rules demand.
- **Recall per attack type, winner, new cut-off:** UDPLag 0.9899, NetBIOS 0.9993, Syn 0.9997, the others 0.9999 or more. Logistic Regression with its old one: UDPLag 0.9434, Syn 0.9949, the others 0.9997 or more.
- **How much is needed?** On 03-11 the first 2,000 flows (24 minutes) are not enough for the winner: 2,777, 3,995, 3,877 and 2,760 false alarms with the first 100, 500, 1,000 and 2,000 flows, 585 with all 5,696 (50 minutes). Nothing in between
  was tested. Logistic Regression is content with 100: 270 and 1,494 missed. On 20-02 the first 500 flows (36 seconds) give the winner, and only the winner, 9,410 false alarms and 54,446 missed, which looks better than the whole calm period. That is no recommendation: such a small set has not yet seen the odd normal flows, and with 100 flows one seed missed 99,999.
- **A calm period with attack flows in it ruins the cut-off.** With 1% attack flows mixed in (58), the winner misses 29,578 attacks on 03-11 instead of 88, Logistic Regression 148,007 instead of 1,476. With 5%: 30,253 and 167,927.
  The reason is simple: with more than 0.5% attack flows in it, the cut-off lands among the attacks. On 20-02 nothing is left to ruin.
- **It lasts only roughly.** Asked for 0.5%, the winner gives 1.1% false alarms over the rest of 03-11. By tenths of the later benign flows: 2.9, 0.8, 1.0, 0.5, 1.3, 3.3, 1.2, 0.4, 0.0 and 0.0%. It jumps with the traffic
  and does not simply get worse with time. With the old cut-off it was up to 29%.

**How well do the scores rank attack above normal flows, whatever the cut-off?** Area under the ROC curve on the same test flows, median of 5 seeds, lowest and highest in brackets. 1 is perfect, 0.5 is guessing. Added on 29 December; the reviewer
had computed the same medians with separate code.

| Model | 03-11 | 20-02 |
|---|---|---|
| Winner of the search | 1.0000 (1.0000 to 1.0000) | 0.7718 (0.6873 to 0.8001) |
| XGBoost, the paper's columns | 0.9996 (0.9995 to 0.9997) | 0.5463 (0.5152 to 0.5881) |
| Random Forest | 0.9989 (0.9986 to 0.9992) | 0.5462 (0.4401 to 0.5794) |
| Logistic Regression | 0.9992 (0.9992 to 0.9992) | 0.0823 (0.0818 to 0.0824) |
| SVM | 0.9989 (0.9987 to 0.9991) | 0.0821 (0.0820 to 0.0830) |
| Naive Bayes | 0.9472 (0.9472 to 0.9472) | 0.1823 (0.1823 to 0.1823) |

- On 20-02 Logistic Regression, SVM and Naive Bayes rank attack flows *below* most normal ones. There the scores are the problem, and no cut-off repairs that.
- The winner ranks best on both days, but on 20-02 not well enough to be useful. Its 1.0000 on 03-11 is rounded; it still makes errors there.

Repeat it with `src/local_cutoff.py winner`, `paper`, `evaluate`, `ranking`, in this order. The live demo is unchanged. Report: [local cut-off](results/local_cutoff.json).

## A different network (20-02 reviewed 24 December 2026, 21-02 withdrawn)

> **Correction:** nearly all "benign" flows on 21-02 are almost certainly the HOIC attack's own connections
> recorded from the server's side: same hour, same byte counts, directions swapped. False positive rates, AUC and every cut-off based on that day are therefore
> **not valid** and are marked so below. Recall on its attack flows and all 20-02 figures stand.

The same three models, trained on 01-12 only, tested on two days of CSE-CIC-IDS2018, a different network recorded by
the same institute. Nothing from it was used for training, filling gaps or tuning. The rules were fixed before any score was
seen. Seed 42, default 0.5 cut-off.

| Test day | Model | False positive rate | Recall per attack type |
|---|---|---|---|
| 20-02 | Always attack | 1.0000 | LOIC-HTTP 1.0000 |
| | Packet-size rule | 0.0011 | LOIC-HTTP 0.0000 |
| | Logistic Regression | 0.3911 | LOIC-HTTP 0.0087 |
| | Random Forest | 0.1259 | LOIC-HTTP 0.4954 |
| | XGBoost | 0.1329 | LOIC-HTTP 0.4954 |
| 21-02 (partial day) | Always attack | not valid | HOIC 1.0000, LOIC-UDP 1.0000 |
| | Packet-size rule | not valid | HOIC 0.0000, LOIC-UDP 0.0000 |
| | Logistic Regression | not valid | HOIC 0.7615, LOIC-UDP 1.0000 |
| | Random Forest | not valid | HOIC 0.7615, LOIC-UDP 0.0000 |
| | XGBoost | not valid | HOIC 0.0000, LOIC-UDP 0.0000 |

Test flows: 500,000 benign and 100,000 LOIC-HTTP on 20-02; 360,833 benign, 100,000 HOIC and 1,730 LOIC-UDP on 21-02.

- **No model is usable there.** Logistic Regression, used in the live demo, flags 39% of benign flows on 20-02. XGBoost
  catches none of the attacks on 21-02. The near-perfect scores above do not carry over.
- **Why 21-02's benign flows cannot be used.** 358,668 of the 360,833 fall in the clock hour of the HOIC attack. Of those, 358,523
  send exactly 935 bytes to a port of 1024 or higher, the size of the web server's answer to a HOIC request. All 358,523 also
  have both byte counts of a HOIC flow with the directions swapped; none of the 2,165 benign flows outside that hour does. Those 2,165 are too few for a false positive rate ([report](results/ids2018_labels.json)).
- **The 0.7615 on HOIC is not real detection.** 76,147 of the 100,000 sampled HOIC flows are empty: two packets, one way, no
  data. Logistic Regression and Random Forest flag every one of those and none of the 23,853 that carry a request.
  XGBoost flags none of either.
- **20-02 does not show this problem.** Only 47 of its 500,000 sampled benign flows link the victim to one of the 10 attacking
  addresses. Without them Logistic Regression still flags 0.3911, and the other two models change by at most 0.0001.
- **Errors in this dataset are known.** Liu et al. (2022, below) report many, labelling included.
- **It is not a unit or naming error, as far as the checks can show.** Twelve rules, such as rate = packets / duration, hold for
  every sampled flow of both datasets, and the columns line up ([report](results/ids2018_columns.json)).
- **Diagnosis, with cut-offs read off the test day itself:**

  | Test day | Model | AUC | Recall at false positive rate 0.001 | at 0.01 |
  |---|---|---|---|---|
  | 20-02 | Logistic Regression | 0.1735 | 0.0000 | 0.0000 |
  | | Random Forest | 0.7352 | 0.0000 | 0.0000 |
  | | XGBoost | 0.7716 | 0.0000 | 0.3597 |
  | 21-02 | Logistic Regression | not valid | not valid | not valid |
  | | Random Forest | not valid | not valid | not valid |
  | | XGBoost | not valid | not valid | not valid |

  On 20-02 no cut-off rescues any model; Logistic Regression ranks most attacks below benign traffic.
- **Limits:** none of these three attack labels occurs in 01-12, so the missed attacks mix two causes, a new network and new attack
  types. The false alarms on 20-02 concern normal traffic only, so new attack types cannot explain them. 21-02 stops at Excel's
  row limit. The models were
  trained again without a duplicate column that the new data lacks; on 03-11 that leaves XGBoost unchanged and moves Random
  Forest from 866 to 685 false alarms and from 1,351 to 2,797 missed attacks.

Full report: [new network](results/new_network.json). It still holds the 21-02 false positive rates, AUC and cut-offs that
are withdrawn above.

## Training on one day of the other network (reviewed 24 December 2026)

Does adding 20-02 to the training data fix the failure above? **Mostly not: false alarms fall, but the models stop catching
HOIC.** Rules, code and label checks were committed before any score was seen. Seed 42, default 0.5 cut-off, nothing tuned.

Test set N is made of two days: 500,000 benign flows of 22-02 and the 101,730 attack flows of 21-02, because the benign labels of 21-02
cannot be used. The second test is 03-11, to see what the change costs on the first network.

| Model | Trained on | FPR on N | HOIC, empty | HOIC, with requests | LOIC-UDP | FPR on 03-11 | Missed on 03-11 |
|---|---|---|---|---|---|---|---|
| Logistic Regression | 01-12 (before) | 0.3558 | 1.0000 | 0.0000 | 1.0000 | 0.0064 | 353 |
| Logistic Regression | 01-12 + 20-02 (after) | 0.1108 | 0.0000 | 0.0000 | 0.9936 | 0.0044 | 2,873 |
| Logistic Regression | 20-02 only (control) | 0.0116 | 0.0000 | 0.0000 | 0.9954 | 0.0011 | 600,474 |
| Random Forest | 01-12 (before) | 0.2177 | 1.0000 | 0.0000 | 0.0000 | 0.0120 | 2,797 |
| Random Forest | 01-12 + 20-02 (after) | 0.0043 | 0.0000 | 0.0000 | 1.0000 | 0.0042 | 47,474 |
| Random Forest | 20-02 only (control) | 0.0045 | 0.1757 | 0.0000 | 1.0000 | 0.0008 | 600,899 |
| XGBoost | 01-12 (before) | 0.1576 | 0.0000 | 0.0000 | 0.0000 | 0.0206 | 66 |
| XGBoost | 01-12 + 20-02 (after) | 0.0005 | 0.0000 | 0.0000 | 1.0000 | 0.0237 | 335 |
| XGBoost | 20-02 only (control) | 0.0000 | 0.0000 | 0.0000 | 0.9942 | 0.0001 | 600,909 |

- **Fewer false alarms:** XGBoost goes from 0.1576 to 0.0005 on N and Random Forest from 0.2177 to 0.0043.
- **HOIC is lost.** Before, two models caught the empty HOIC flows. After, all three miss every HOIC flow. No model, before or after,
  catches HOIC flows that carry requests. Random Forest and XGBoost gain LOIC-UDP, but that is only 1,730 flows,
  and not a new attack for them: T15 found that 797 of the raw 20-02 flows labelled LOIC-HTTP are a UDP flood, and some were in this training sample.
- **It costs accuracy on 03-11.** Random Forest misses 47,474 attacks instead of 2,797, mostly SYN floods.
- **On N our own data adds nothing visible.** Training on 20-02 alone does as well there, and for Logistic Regression better (0.0116 against
  0.1108 false positive rate). On 03-11 that control is useless: it misses nearly every attack.

**Repeated without the two window-size columns and the segment-size column**, which may identify a tool instead of an attack:

| Model | Trained on | FPR on N | HOIC, empty | HOIC, with requests | LOIC-UDP | FPR on 03-11 | Missed on 03-11 |
|---|---|---|---|---|---|---|---|
| Logistic Regression | 01-12 (before) | 0.1623 | 1.0000 | 0.0000 | 1.0000 | 0.0089 | 645 |
| Logistic Regression | 01-12 + 20-02 (after) | 0.1899 | 1.0000 | 0.0014 | 0.9936 | 0.0091 | 3,105 |
| Logistic Regression | 20-02 only (control) | 0.0842 | 0.7876 | 0.0000 | 0.9965 | 0.0010 | 600,900 |
| Random Forest | 01-12 (before) | 0.2133 | 1.0000 | 0.0000 | 0.0000 | 0.0187 | 3,361 |
| Random Forest | 01-12 + 20-02 (after) | 0.0855 | 0.1383 | 0.0000 | 1.0000 | 0.0052 | 56,302 |
| Random Forest | 20-02 only (control) | 0.0776 | 0.1757 | 0.0000 | 1.0000 | 0.0002 | 600,909 |
| XGBoost | 01-12 (before) | 0.2562 | 1.0000 | 0.0000 | 0.9555 | 0.0305 | 675 |
| XGBoost | 01-12 + 20-02 (after) | 0.0615 | 0.2930 | 0.0000 | 1.0000 | 0.0273 | 4,715 |
| XGBoost | 20-02 only (control) | 0.0187 | 0.2844 | 0.0000 | 0.9942 | 0.0001 | 600,868 |

- Much of the gain in false alarms depends on those columns: after training on both, XGBoost is at 0.0615 without them and 0.0005 with them.
  For Logistic Regression the gain is gone (0.1623 before, 0.1899 after).
- Most of the false alarms after training on both networks are on empty benign flows. Without the window size an empty HOIC flow and an empty benign flow are hard to
  tell apart, so catching one means flagging the other.
- **Limits:** N's benign and attack flows come from different days, so AUC and recall at a fixed false positive rate may partly
  separate the days. 21-02 and 22-02 are partial days. One seed, one extra day, one new attack type in training (LOIC-HTTP).

Full reports: [training on both networks](results/adapt_network.json), [reversed-connection check](results/ids2018_reversed.json).

## Counting flows per target instead of judging each flow (reviewed 24 December 2026)

No model. Flows are counted per destination address in 10-second windows on the raw, unsampled files. A window is flagged if its
count is above both the address's own calm level (mean plus 3 standard deviations) and the 99.9th percentile of all calm
address-windows. The calm period is the traffic before the day's first attack flow; labels were used only to find it and to
score the alerts. Rules and code were committed before scoring. Nothing was tuned.

| 20-02 | Attack windows caught | Attack flows in flagged windows | First attack flow to first alert |
|---|---|---|---|
| LOIC-HTTP flood, 10:13 to 11:16 | 376 of 378 | 574,668 of 575,394 | 16 s |
| UDP flood, 13:14 to 13:29 | 0 of 56 | 0 of 797 | never |
| Whole day | 376 of 434 (0.8664) | 574,668 of 576,191 (0.9974) | 16 s |

False alarms: 37 in 10.2 hours, 3.61 an hour, or 5.07 an hour over the 7.3 busy hours. All 37 are on two internal service
addresses, 169.254.169.254 (29, Amazon's instance metadata service) and 172.31.0.2 (8, most likely the network's DNS server).

- **01-12 and 03-11 are not scored.** Their calm periods last 0 and 2.2 seconds, and the rule fixed beforehand asks for 10 minutes.
  So this is one day, one network and one victim.
- **It misses floods made of few flows.** The second condition came out at 683 flows per 10 seconds for every address: a flood below about
  68 flows a second at one address is invisible to this rule. The UDP flood peaks
  at 25 flows in a window, because each of its flows is a long stream of packets. Counting flows cannot see that. Counting packets can, at a price: see the next section.
- **The easy flood was easy.** The victim normally gets 0.3 flows per window and got a median of 1,530 during the HTTP flood.
- **HOIC, the attack the models miss, is untested here:** its file has no addresses. 22-02 has none either.
- It sees floods, not slow attacks, and a sudden rush of real visitors would look the same.
- The 16 seconds are a best case. Flows are counted at their start time, but the flow recorder reports a flow only once it ends.
- 20-02 is stamped with a 12-hour clock without AM/PM, corrected as described in [dataset.md](dataset.md).

**What each part of the rule does alone.** A diagnosis on the same day, made after the scores were seen:

| Rule | HTTP windows caught | UDP windows caught | False alarms |
|---|---|---|---|
| z-score above 3 on the whole network's flow rate, closest to the paper's idea | 96 of 378 | 0 of 56 | 4 network windows |
| z-score above 3 per address | 378 of 378 | 51 of 56 | 368,889 address-windows |
| Percentile alone | 376 of 378 | 0 of 56 | 1,418 address-windows |
| Both conditions, the rule fixed beforehand | 376 of 378 | 0 of 56 | 37 address-windows |

- Over the whole network, normal traffic hides three quarters of the flood. Per address it stands out, but so does every small change on a
  quiet address. 102,874 of the 368,889 false alarms are on addresses never seen in the calm period; 266,015 remain without them.
- False alarms in the first row are windows of the whole network, not address-windows, so they do not compare with the other rows.
- The paper gives no cut-off, window length or per-address use. The 3 and the 10 seconds are choices made here, so this tests the
  paper's idea, not the paper's detector.

Full reports: [counting per target](results/watch_crowd.json), [each rule alone](results/compare_rules.json).

## Counting packets as well as flows (phase 2, reviewed 29 December 2026)

**It catches the flood that flow counting missed, and raises about 30 times as many false alarms. It stays offline.** This is a repair on a known case: the idea comes from the UDP flood missed on
this very day, and no other day has both addresses and a calm period to test it on.

Everything is as in the section above: the same raw 20-02 file, 10-second windows, calm period and two conditions. New is a second quantity, the forward packets sent to each address. Its limit comes from
the calm period too and was set once. Code and open decisions were committed before the run. Flows alone, dated by the start, gives the numbers of the section above exactly.

**A: every flow and its packets counted at the flow's start.** A best case, because the packets of up to 120 seconds are counted before they were sent. Limits: 683 flows, 1,551 packets.

| Rule | HTTP windows caught | First alert | UDP windows caught | First alert | False alarms | Per hour | Addresses |
|---|---|---|---|---|---|---|---|
| Flows alone | 376 of 378 | 16 s | 0 of 56 | never | 37 | 3.6 | 2 |
| Packets alone | 377 of 378 | 16 s | 56 of 56 | 3 s | 1,121 | 109.5 | 115 |
| Either one | 377 of 378 | 16 s | 56 of 56 | 3 s | 1,121 | 109.5 | 115 |

**B: counted at the flow's end,** when a real flow recorder reports it. Limits: 684 flows, 1,532 packets.

| Rule | HTTP windows caught | First alert | UDP windows caught | First alert | False alarms | Per hour | Addresses |
|---|---|---|---|---|---|---|---|
| Flows alone | 376 of 378 | 16 s | 0 of 49 | never | 37 | 3.6 | 2 |
| Packets alone | 377 of 378 | 16 s | 49 of 49 | 123 s | 1,135 | 110.5 | 118 |
| Either one | 377 of 378 | 16 s | 49 of 49 | 123 s | 1,135 | 110.5 | 118 |

"First alert" is counted from the start of the flood's first attack flow. In B the UDP flood has 49 windows instead of 56, because its flows end in fewer windows than they start in.

- **By the condition fixed beforehand it is not for the live page.** Asked for: at least half of the UDP flood's windows and at most 74 false alarms, twice the 37 of flow counting. The first half is met, the second is missed by far.
- **"Either one" is the same as packets alone here.** All 37 false alarms of the flow rule are flagged by the packet rule too, so the flow rule adds none of its own: 1,084 (A) and 1,098 (B) come from packets only.
- **Where the false alarms come from (B):** 118 addresses, led by 23.15.8.129 (120), 23.219.88.11 (119), 169.254.169.254 (82), 23.15.8.139 (81) and 23.219.88.59 (77). At most of the ten worst, a window
  typically holds one single flow with about 2,100 to 4,200 packets. That looks like ordinary large transfers, but we did not check it. 285 are on addresses never seen in the calm period, which only have to pass the limit. None is on the victim.
  Nine of these ten are public addresses outside the watched network, so there the rule mostly flags traffic going out, not attacks on the network's own machines.
- **The rule was too loose from the start.** Inside the calm period that set its limit it already flags 280 windows (B), about 159 an hour, more than afterwards. The percentile lets through at most 366 of the 365,830 calm address-windows by design.
  For flows, the second condition, the address's own level, cuts that to 16. For packets it leaves 288 (A), because a quiet address with one large transfer passes both.
- **In real use the UDP alert comes after two minutes at the earliest, not after 3 seconds.** The recorder cuts a flow after 120 seconds and reports it only then. In the HTTP flood enough flows end at once, so its 16 seconds hold in B as well.
- **Why packets see it:** the UDP flood is small only in flows. Its 797 flows carry 89 million packets, about 62 times as many as the 575,394 flows of the HTTP flood. The victim normally gets 0.8 packets per window; the quietest flood window in B has 448,815, almost 300 times the limit. So a higher limit might separate the two, but choosing
  one now, after seeing this, would be fitting the rule to the answer. None was tried.

**Which method catches which attack.** From existing reports; an empty cell means not measured. The flow models' share of the UDP flood rests on only 139 flows, see below. Their HTTP column leaves these 139 out, so it differs slightly from the older report (Random Forest 0.4472, there 0.4466).

| Method | Reflection attacks, 03-11 | False alarms, 03-11 | HTTP flood, 20-02 | UDP flood, 20-02 | False alarms, 20-02 |
|---|---|---|---|---|---|
| Logistic Regression (share of flows) | 0.9988 or more | 502 of 56,965 benign flows | 0.0000 | 0.0000 | 51,149 of 396,063 benign flows |
| Random Forest (share of flows) | 0.9988 or more | 2,196 of 56,965 benign flows | 0.4472 | 0.0000 | 68,819 of 396,063 benign flows |
| XGBoost, the paper's columns (share of flows) | 0.9997 or more | 2,608 of 56,965 benign flows | 0.4616 | 0.2590 | 67,328 of 396,063 benign flows |
| Winner of the search (share of flows) | 1.0000 (rounded) | 6,862 of 56,965 benign flows | 0.4961 | 1.0000 | 108,708 of 396,063 benign flows |
| Counting flows per target, dated by the end (windows) | | | 376 of 378 | 0 of 49 | 37 address-windows in 10.3 hours |
| Counting packets per target, dated by the end (windows) | | | 377 of 378 | 49 of 49 | 1,135 address-windows in 10.3 hours |

- **The two methods miss different things.** The flow models recognise the reflection attacks of the network they were trained on, even Portmap, which was not in training, but at best half of the flood on another network. Counting needs no training, only a calm period. There it sees the HTTP flood with few false alarms, and the UDP flood only with many.
- **Do not compare the columns as if they were one measure.** The models are judged by the share of flows, counting by the share of 10-second windows. False alarms are flows in one case and address-windows in the other.
  On 20-02 the models were tested on a sample with 396,063 benign flows, counting on the whole file with 7,372,557. On the full day the models' false alarms would be far more than shown.
- SVM and Naive Bayes are left out to keep the table short. Both missed 99.9% or more on 20-02; their numbers are in the section on the local cut-off.
- Reflection attacks are Portmap, NetBIOS, LDAP and MSSQL; the lowest of the four recalls is shown. The models use the cut-off they were trained with, medians of 5 seeds.
- Counting is not scored on 03-11: only 2.2 seconds of traffic come before the first attack. The empty cells mean that.

**The flow models on the UDP flood alone,** added after the review and checked by the reviewer, from scores saved earlier, nothing trained. The sample holds only 139 of its 797 flows (the labels call both floods LOIC-HTTP; these are the UDP ones), so read this as a hint. Old cut-off, 5 seeds:

| Model | Caught of 139, median | Lowest to highest |
|---|---|---|
| Winner of the search | 139 | 139 to 139 |
| XGBoost | 36 | 0 to 36 |
| Naive Bayes | 4 | 4 to 4 |
| Logistic Regression, SVM, Random Forest | 0 | 0 to 0 |

The winner also flags 108,708 of the 396,063 benign flows of that sample, more than a quarter, so its full score is no working detector.

- **Only the network's own addresses?** A diagnosis made after scoring: 145 of the packet rule's false alarms, for A and B alike, are on the network's own addresses (172.31.x.x, 32 of them). That is far fewer, but still above the 74 allowed, so it would not have changed the decision.

The reviewer counted the raw file again with separate code: all numbers equal, except one window of B's 1,135, which depends on how the standard deviation is defined.

Repeat it with `src/watch_packets.py` (`--own-addresses` for the diagnosis) and `src/local_cutoff.py udp`. The rule is not in the live demo; its page now says that the missed UDP flood had few flows but very many packets, instead of "small".
Reports: [packets per target](results/watch_packets.json), [UDP flood per model](results/local_cutoff.json) under `udp_flood`.

## Showing the models how much traffic a target gets (phase 2, reviewed 29 December 2026)

**On the other network, both models get better with this context, and both stay far behind simple counting without a model.** Counting reaches a balanced accuracy of 0.995, where 0.5 is guessing. With flow and context columns together the models reach 0.52 and 0.66, with context alone 0.67 and 0.81, and that 0.81 costs an alarm on 39% of all normal flows.
This was a repair on a known case: the idea comes from 20-02, which had been seen.

Every model so far judges one flow alone. Here each flow also gets three values about its target, for the 10-second window in which the flow ends: log(1 + flows), log(1 + forward packets), and the target's share of all flows of that window.
They are counted on the whole raw files. No address is given to a model. The values are known only when the window is over.

Same training day (01-12), settings and test flows as before, 5 seeds, usual cut-off, medians. "Both" is the paper's 20 columns plus the three new ones.

20-02 (another network, decides) has 396,063 benign and 100,000 attack flows: 99,861 of the HTTP flood and 139 of the UDP flood. 03-11 (same network, proves little) has 51,269 and 419,805; 98 of its benign flows go to the attacked address.

| Day | Method | Columns | False alarms | Missed attacks | HTTP flood caught | UDP flood caught | Benign to the attacked address flagged | Balanced accuracy | With the local cut-off | Area under the curve |
|---|---|---|---|---|---|---|---|---|---|---|
| 20-02 | Logistic Regression | flow only | 51,149 | 99,999 | 1 | 0 |  | 0.435 | 0.496 | 0.082 |
| 20-02 | Logistic Regression | context only | 436 | 65,138 | 34,731 | 131 |  | 0.674 | 0.539 | 0.988 |
| 20-02 | Logistic Regression | both | 1,422 | 95,544 | 4,456 | 0 |  | 0.520 | 0.540 | 0.587 |
| 20-02 | XGBoost | flow only | 67,328 | 53,865 | 46,099 | 36 |  | 0.644 | 0.499 | 0.546 |
| 20-02 | XGBoost | context only | 153,536 | 13 | 99,848 | 139 |  | 0.806 | 0.508 | 0.806 |
| 20-02 | XGBoost | both | 29,730 | 60,263 | 39,598 | 139 |  | 0.661 | 0.498 | 0.703 |
| 20-02 | **Counting flows per target, no model** | | 2,655 | 268 | 99,732 | 0 | | **0.995** | | |
| 20-02 | Counting packets per target, no model | | 5,514 | 13 | 99,848 | 139 | | 0.993 | | |
| 03-11 | Logistic Regression | flow only | 467 | 661 |  |  | 1 | 0.995 | 0.995 | 0.999 |
| 03-11 | Logistic Regression | context only | 9 | 2,295 |  |  | 9 | 0.997 | 0.993 | 0.998 |
| 03-11 | Logistic Regression | both | 13 | 774 |  |  | 8 | 0.999 | 0.996 | 1.000 |
| 03-11 | XGBoost | flow only | 2,412 | 289 |  |  | 5 | 0.976 | 0.990 | 1.000 |
| 03-11 | XGBoost | context only | 1,708 | 2,053 |  |  | 12 | 0.981 | 0.985 | 0.997 |
| 03-11 | XGBoost | both | 763 | 43 |  |  | 17 | 0.993 | 0.995 | 1.000 |

The usual cut-off decides. The local cut-off is the earlier one: at most 0.5% flagged of 20-02's calm flows, or of the earliest tenth of 03-11's normal flows. An area of 0.5 is guessing. An empty cell does not apply; 03-11 has no calm period, so no counting rule.

![Balanced accuracy with and without context](figures/context_features.png)

The three answers, by rules fixed before the run:

| | Logistic Regression | XGBoost |
|---|---|---|
| Does context help on 20-02 (both against flow only, all 5 seeds)? | yes, 0.435 to 0.520 | yes, 0.644 to 0.661 |
| Better than counting? | **no**, in none of 5 seeds | **no**, in none of 5 seeds |
| No harm on 03-11? | none, +0.004 | none, +0.017 |

- **"Yes, context helps" is a weak yes.** Logistic Regression goes from worse than guessing to about guessing and still misses 96% of the attacks. XGBoost raises fewer than half as many false alarms, but misses more attacks than before (60,263 instead of 53,865).
- **By the rule fixed before the run: a model that does not beat counting has only learned to count.** Here the models even count worse than the rule does.
- **The old columns hold the models back.** On 20-02 context only has a higher balanced accuracy than both together, for both models: what the 20 flow columns taught on one network seems to mislead on the other. For XGBoost that is a trade, with 153,536 false alarms instead of 29,730.
- **Why counting wins:** both of its limits come from 20-02's own calm traffic. One is for the whole network (99.9% of all calm targets and windows lie below it); that is the one the flood has to pass, because the victim is usually almost silent. The other is each target's own usual level, which mainly keeps busy targets quiet.
  The models learned what "many" means on 01-12, where the target of a typical attack flow gets about 72,000 flows in 10 seconds (printed by `src/context_features.py try`). In the HTTP flood of 20-02 it is about 1,700, and in the UDP flood 20, which is also why counting flows misses that one.
  This fits the result but was not tested separately. The calm period is an advantage of counting: the models at the usual cut-off did not see it.
- **The local cut-off does not rescue them.** With T26's cut-off (0.5% of the calm flows) no model on 20-02 gets above 0.54.
- **Context only ranks well with Logistic Regression** (area under the ROC curve 0.988), so there its cut-off is the larger problem. No other cut-off was tried.
- **Why 03-11 proves little:** nearly all attack flows of a day go to one address and almost no benign flow does (102 of 56,965), so "many flows to this target" is almost the label itself. The price shows in the few benign flows to that address: with both sets XGBoost flags 17 of 98 instead of 5.
- **The 0.995 hides a miss:** counting flows catches none of the UDP flood, but only 139 of the 100,000 attack flows belong to it. And it is one day of one network.
- **"All 5 seeds" says little for Logistic Regression,** which hardly changes between seeds. For XGBoost the narrowest win is only 0.001, but its worst run with both sets still beats its best with flow only.
- 297 of the 103,937 calm flows that set the local cut-off end after the flood began, so their context comes from a window with attack traffic in it. For flows to other targets only the share changes, a little downwards. They were kept, as fixed before the run.

Flow only gives exactly the earlier numbers, and limits and false alarms of both counting rules are those of the section above. The live demo is unchanged. The reviewer counted both days again from the raw files, recomputed every result at the usual cut-off and trained own models with other libraries: same numbers, same picture.

Report: [context features](results/context_features.json).

## The two-stage detector: its parts, the window length, and live (T30, reviewed 1 January 2027)

**Packets add nothing on the two new networks.** Flows alone catch the same 44 of 50 and 24 of 24 flood windows, with 19 and 5 false alarms instead of 21 and 7. Packets matter only for the UDP flood of 20-02, the day on which the detector was designed.
The live version gives exactly the offline answers, but for that UDP flood the alert comes 130 seconds after the start.

Nothing about the detector changed: tag `detector-frozen-2`, margin 0.75. Both new networks had been seen by then, so the tables explain the test and are no new test. The rules are in the [plan](detector-plan.md), committed before the first run.

### What each part contributes
Each part's highest calm level was learned again in the same way.

| Variant | 20-02, 10 s: HTTP, of 378 | UDP, of 49 | False alarms | 20-02, 60 s: HTTP, of 64 | UDP, of 14 | False alarms | CIC-IDS2017, of 50 | False alarms | BOUN, of 24 | False alarms |
|---|---|---|---|---|---|---|---|---|---|---|
| **The detector** | 377 | 49 | 1 | 63 | 14 | 4 | 44 | 21 | 24 | 7 |
| Flows only | 377 | **0** | 0 | 63 | **0** | 3 | 44 | 19 | 24 | 5 |
| Packets only | **0** | 49 | 1 | 61 | 14 | 1 | **17** | 2 | **10** | 2 |
| Flows, packets and sources | 377 | 49 | 1 | 63 | 14 | 4 | 44 | 21 | 24 | 8 |
| Without the target's own level (b = 0) | **0** | 49 | 2 | 61 | 14 | 2 | 40 | 16 | 24 | 0 |
| Without the network's level (c = 1) | 378 | 49 | **280** | 63 | 14 | **58** | **10** | 21 | 24 | **99** |
| Without stage 2 | 377 | 49 | 1 | 63 | 14 | 4 | 44 | 21 | 24 | 7 |

Per flow. BOUN has no flows with labels. 20-02 has only 33 normal flows to the victim, CIC-IDS2017 has 6,018.

| Variant | 20-02, 10 s: missed | False | of them to the victim | 20-02, 60 s: missed | False | to the victim | CIC-IDS2017: missed | False | to the victim |
|---|---|---|---|---|---|---|---|---|---|
| **The detector** | 14 | 12 | 2 | 13 | 192 | 1 | 10,389 | 30,820 | 0 |
| Flows only | 153 | 2 | 2 | 152 | 181 | 1 | 10,389 | 30,814 | 0 |
| Packets only | 99,861 | 10 | 0 | 2,061 | 12 | 1 | 159,357 | 6 | 0 |
| Flows, packets and sources | 14 | 12 | 2 | 13 | 192 | 1 | 10,389 | 30,820 | 0 |
| Without b | 99,861 | 13 | 2 | 2,061 | 28 | 16 | 19,218 | 6,541 | 402 |
| Without c | 1 | 788 | 2 | 13 | 715 | 1 | 235,634 | 31,313 | 0 |
| Without stage 2 | 13 | 25 | 15 | 13 | 207 | 16 | 10,389 | 31,270 | 450 |

- **Flows do the work, packets cover one case.** The UDP flood of 20-02 has few flows and very many packets, and only packets see it. No flood on the new networks is of that kind, so the gain from packets is shown on the development day only.
- **The network's level c is the part that matters everywhere.** Without it a quiet address needs only a few flows to look unusual. False alarms rise on 20-02 and BOUN, and on CIC-IDS2017 the limit at the victim rises from 926 to 12,461 flows a minute, so 40 of 50 windows are lost.
- **The target's own level b is a mixed case.** On 20-02 with 10-second windows the whole HTTP flood is lost without it, because the limit is then set by the busiest server: 3,962 flows instead of 564. On CIC-IDS2017 four more windows are lost. On BOUN the detector would have been better without b: same windows, no false alarms. Its level there comes from 80 seconds.
- **Sources as a third signal** change nothing but one more false alarm on BOUN.
- **Stage 2** cannot change a window. It spares 450 normal flows to the victim on CIC-IDS2017, where one address sends all attacks, and 13 of 33 on 20-02. On BOUN it names nobody.
- No variant reaches the 45 windows that CIC-IDS2017 needed.

### What the window length costs
20-02 only, same margin. No length is chosen from this.

| Window | HTTP flood | UDP flood | False alarms | per hour | Seconds to the first alert: HTTP | UDP | Flows a second needed at the victim |
|---|---|---|---|---|---|---|---|
| 5 s | 566 of 756 (75%) | 91 of 91 | 3 | 0.3 | 96 | 123 | 82 |
| 10 s | 377 of 378 | 49 of 49 | 1 | 0.1 | 16 | 123 | 56 |
| 20 s | 188 of 190 | 28 of 28 | 1 | 0.1 | 26 | 123 | 43 |
| 30 s | 126 of 127 | 21 of 21 | 1 | 0.1 | 36 | 133 | 33 |
| 60 s | 63 of 64 | 14 of 14 | 4 | 0.4 | 66 | 163 | 9 |

- **A shorter window is not faster here.** Short windows vary more, so the limit per second is higher, and 5 seconds misses the weaker first part of the HTTP flood: its first alert comes after 96 seconds instead of 16.
- From 10 to 60 seconds the floods are caught about equally well, and the alert comes later as the window grows.
- These times are one sample per flood. They depend on where in a window the flood starts, and they are counted to the end of the window, without the waiting of a live system.

### Live on Kafka and Spark
Two stretches of 20-02 replayed at recorded speed, each flow sent at its end. Spark counts per window, target and source; limits, alerts and sources come from the same functions as offline.

| Compared with the offline tables | 10:10 to 10:20, HTTP flood | 13:10 to 13:20, UDP flood |
|---|---|---|
| Flows sent and counted | 195,421 | 123,586 |
| Windows | 60 of 60 | 60 of 60 |
| Flows, packets and sources per target and window | 34,594, all equal | 32,278, all equal |
| Flows and packets per source | 68,051, all equal | 60,071, all equal |
| Alerts | 36, the same | 14, the same |
| Marked sources | 357, the same | 38, the same |
| Flows dropped as late | 0 | 0 |
| False alarms | 0 | 0 |

| Seconds from the first attack flow to the alert | HTTP flood | UDP flood |
|---|---|---|
| Until the first attack flow ends | 0.0 | **120.0** |
| Until the alerted window closes | 16.0 | 3.0 |
| Waiting for late flows (fixed at 5) | 5.0 | 5.0 |
| Until Spark has the result | 1.6 | 2.3 |
| **Together** | **22.6** | **130.3** |

- **For the UDP flood nearly all of the delay comes from the flow recorder, not from the window or from Spark.** A flow is known only when it ends, and the first flows of this flood end after 120 seconds. A shorter window or a faster computer would not help. Counting packets as they pass would.
- For the HTTP flood 21 of the 22.6 seconds are the window and the fixed wait.
- The margin is thin at the start of the HTTP flood: its first 80 seconds bring about 740 flows a window, where 564 are needed.
- Recorded start times are whole seconds, so each delay can be off by up to a second. One run per flood.
- Both stretches are from the development day, so this shows that the stream works, not that the detector does.
- The live page shows the target, its normal level, the traffic now, the limit, the marked sources and a simulated response. Since T31 all of these are plain counts.

No figure: the tables say it all.

Commands: `python src/detector_parts.py parts`, `count`, `lengths`, `python src/two_stage_live.py --flood http` and `--flood udp`, all on 1 January 2027. Nothing is random, so there is no seed.
Reports: [parts](results/detector_parts.json), [window lengths](results/window_lengths.json), live [HTTP](results/two_stage_live_http.json), [UDP](results/two_stage_live_udp.json).

## The two-stage detector on two networks it had never seen (T29, reviewed 31 December 2026)

**The detector works on one of the two new networks and fails on the other by one window. It is not better than counting flows by the rule fixed before the test.** It was run once, after the tag `detector-frozen-2`, and the result file was committed before it was interpreted.

| Verdict, rules in the [plan](detector-plan.md) | CIC-IDS2017 | BOUN |
|---|---|---|
| At least 90% of the flood windows | **no**: 44 of 50, 88% (45 needed) | yes: 24 of 24 |
| No more false alarms than counting flows | yes: 21 against 26 | yes: 7 against 78 |
| **Works on a new network** | **no** | **yes** |

| Better on both networks than | Answer | Why |
|---|---|---|
| Counting flows | **no** | CIC-IDS2017: 44 windows against 46 |
| Autoencoder | **no** | CIC-IDS2017: more windows (44 against 36) but also more false alarms (21 against 5) |
| Isolation Forest | **no** | The forest never gives an alarm and catches nothing, so it has no false alarms. This flaw of the rule was written down before the test |

### CIC-IDS2017: Wednesday and Friday afternoon, 60-second windows, 10 hours
Rivals with seeds: medians of 5.

| Method | Hulk | GoldenEye | DDoS | **Floods, of 50** | Slowloris | Slowhttptest | False alarms | per hour |
|---|---|---|---|---|---|---|---|---|
| **Two-stage detector** | 18 of 21 | 5 of 8 | 21 of 21 | 44 | 0 of 27 | 3 of 19 | 21 | 2.1 |
| Counting flows | 18 of 21 | 7 of 8 | 21 of 21 | 46 | 0 of 27 | 4 of 19 | 26 | 2.6 |
| Counting packets | 18 of 21 | 8 of 8 | 21 of 21 | 47 | 1 of 27 | 4 of 19 | 104 | 10.4 |
| Entropy, set | 19 of 21 | 6 of 8 | 20 of 21 | 45 | 3 of 27 | 2 of 19 | 37 | 3.7 |
| Entropy, values of the source | 20 of 21 | 8 of 8 | 21 of 21 | 49 | 27 of 27 | 19 of 19 | 488 | 48.6 |
| Isolation Forest, set | 0 of 21 | 0 of 8 | 0 of 21 | 0 | 0 of 27 | 0 of 19 | 0 | 0.0 |
| Isolation Forest, defaults | 0 of 21 | 0 of 8 | 0 of 21 | 0 | 0 of 27 | 0 of 19 | 5 | 0.5 |
| Autoencoder, set | 18 of 21 | 0 of 8 | 18 of 21 | 36 | 0 of 27 | 0 of 19 | 5 | 0.5 |
| Autoencoder, unset | 18 of 21 | 0 of 8 | 20 of 21 | 38 | 0 of 27 | 0 of 19 | 14 | 1.4 |

| Method | Missed attack flows | Falsely flagged flows | of them to the victim | Balanced accuracy |
|---|---|---|---|---|
| **Two-stage detector** | 10,389 | 30,820 | 0 | 0.958 |
| Counting flows | 8,058 | 40,589 | 474 | 0.952 |
| Counting packets | 7,345 | 46,670 | 491 | 0.947 |
| Isolation Forest, set | 380,688 | 0 | 0 | 0.500 |
| Isolation Forest, defaults | 380,688 | 1,149 | 0 | 0.499 |
| Autoencoder, set | 31,988 | 351 | 342 | 0.958 |
| Autoencoder, unset | 23,283 | 4,424 | 375 | 0.965 |
| XGBoost, trained on 01-12 | 348,113 | 98,148 | 4,479 | 0.451 |
| Random Forest, trained on 01-12 | 363,631 | 90,637 | 3,809 | 0.442 |
| Logistic Regression, trained on 01-12 | 309,858 | 97,963 | 1,742 | 0.502 |

### BOUN: two recordings of 8 minutes, 10-second windows
| Method | TCP file, of 12 | False alarms | UDP file, of 12 | False alarms | **Both, of 24** | **False alarms** |
|---|---|---|---|---|---|---|
| **Two-stage detector** | 12 | 2 | 12 | 5 | 24 | 7 |
| Counting flows | 12 | 46 | 12 | 32 | 24 | 78 |
| Counting packets | 8 | 24 | 9 | 9 | 17 | 33 |
| Entropy, set | 0 | 0 | 0 | 0 | 0 | 0 |
| Entropy, values of the source | 4 | 5 | 10 | 7 | 14 | 12 |
| Isolation Forest, set | 0 | 0 | 0 | 0 | 0 | 0 |
| Isolation Forest, defaults | 0 | 0 | 0 | 23 | 0 | 23 |
| Autoencoder, set | 12 | 15 | 12 | 4 | 24 | 19 |
| Autoencoder, unset | 12 | 39 | 12 | 58 | 24 | 97 |

### What failed first
- **The weak minutes of the floods.** At the web server the limit was about 926 flows a minute. The detector missed three minutes of GoldenEye with 312 to 776 attack flows, and three of Hulk with 21 to 202, after its main part had ended. Every minute above the limit was caught.
  Counting flows caught two of the three GoldenEye minutes.
- **Slow attacks.** Slowloris 0 of 27 and Slowhttptest 3 of 19 windows. They need few flows by design. The plan says that they do not decide, but a user must know it.
- **Naming the sources on BOUN.** In all 24 right alerts more than 1,000 sources would have been needed, so the detector named none and only said "protect the target". The source addresses there are random, so this is the intended answer, but it does not test stage 2.

### What held
- Far fewer false alarms on BOUN than counting flows: 7 against 78, with the same windows caught. The normal level came from only 80 seconds.
- On CIC-IDS2017 stage 2 flagged none of the 6,018 normal flows to the attacked server; counting flows flagged 474. That is easy there: all attacks arrive from one address. Its false alarms still flag 30,820 normal flows to other addresses.
- The three models trained on 01-12 do not work on this third network either: balanced accuracy 0.451 (XGBoost), 0.442 (Random Forest) and 0.502 (Logistic Regression), at or below guessing. It is the second new network with the same answer.

### Limits
- 44 of 50 has a 95% range of 75% to 97%, so the 90% line lies inside it. The verdict stays no.
- The six missed windows hold 2,146 of the 369,390 flood flows (0.6%). That stands beside the 88%, not in its place: the rule counts windows.
- CIC-IDS2017 has one victim, one attacking address and three floods; BOUN has one victim and 14 minutes of test time. Its false alarms per hour (18 and 44) are projected from 7 minutes each.
- The setting was chosen on one day of one network.

First alert: at the end of the first or second minute on CIC-IDS2017 (times there are known to the minute only), 9 to 10 seconds after the start on BOUN.

### Found after the test: most false alarms on CIC-IDS2017 are the server's own answers
An explanation, not a correction. **The published numbers stay 21 and 26, and every verdict is the same without these alarms, because the missed windows decide.**

| False alarms | Two-stage detector | Counting flows |
|---|---|---|
| For 172.16.0.1, the attackers' translated address, during the Friday flood | 19 | 19, the same minutes |
| All others | 2 | 7 |
| **Total, as published** | **21** | **26** |

172.16.0.1 is the attacker, so an alert for it as a target looks wrong. In the raw Friday file the traffic is the web server answering the flood:

| Flows from port 80 of 192.168.10.50 to 172.16.0.1 | Whole file | In the 19 minutes |
|---|---|---|
| All | 31,343 | 30,817 |
| Labelled BENIGN | 31,340 | 30,814 |
| To a port that the attacker used in a flow labelled DDoS | 31,149 (99%) | 30,627 (99%) |
| The same, in that minute or the one before | 25,057 (80%) | 24,664 (80%) |

- The 99% alone proves little: the attacker used 70% of all client ports at some time in that file, so most matches could be chance. The last row is the better evidence: about 12% would match by chance, 80% do.
- So these flows belong to the attack but carry the label BENIGN, the same kind of label error as on 21-02. They are also nearly all of the "falsely flagged flows" of this network: 30,814 of 30,820.
- A detector that looks only at where traffic goes cannot tell an attacker who receives many answers from a victim. In use it would point at the right address for the wrong reason.

Command: `python src/check_replies.py`, 1 January 2027, no seed. Report: [answers to the flood](results/replies_to_the_flood.json).

Report: [test](results/two_stage_test_v2.json), with 95% ranges and every seed.

## The two-stage detector, version 2: development on 20-02 (reviewed 31 December 2026)

**Still the development day, so still no proof.** After the review of version 1 its margins got a finer list, stage 2 now stops at the target's own usual level, and the rivals were set on this day too.
Rules and reasons: "Version 2" in the [plan](detector-plan.md), pushed before the code was changed. Every choice was made with the results on 20-02 in view. State: tag `detector-frozen-2`.

| Signals | Margin | 10 s: HTTP, of 378 | UDP, of 49 | False alarms | 60 s: HTTP, of 64 | UDP, of 14 | False alarms |
|---|---|---|---|---|---|---|---|
| F, P | 0 | 378 | 49 | 74 | 63 | 14 | 176 |
| F, P | 0.25 | 377 | 49 | 11 | 63 | 14 | 19 |
| F, P | 0.5 | 377 | 49 | 1 | 63 | 14 | 6 |
| F, P | **0.75** | 377 | 49 | 1 | 63 | 14 | 4 |
| F, P | 1 | 343 | 49 | 1 | 63 | 14 | 3 |
| F, P | 1.25 | 321 | 49 | 1 | 63 | 14 | 2 |
| F, P | 1.5 | 226 | 49 | 1 | 63 | 14 | 1 |
| F, P | 2 | 20 | 49 | 0 | 63 | 14 | 0 |
| F | 0 | 378 | 1 | 69 | 63 | 1 | 171 |
| F | 0.25 | 377 | 0 | 8 | 63 | 0 | 16 |
| F | 0.5 | 377 | 0 | 0 | 63 | 0 | 5 |
| F | 0.75 | 377 | 0 | 0 | 63 | 0 | 3 |
| F | 1 | 343 | 0 | 0 | 63 | 0 | 2 |
| F | 1.25 | 321 | 0 | 0 | 63 | 0 | 1 |
| F | 1.5 | 226 | 0 | 0 | 63 | 0 | 0 |
| F | 2 | 20 | 0 | 0 | 63 | 0 | 0 |
| P | 0 | 0 | 49 | 6 | 63 | 14 | 6 |
| P | 0.25 | 0 | 49 | 3 | 63 | 14 | 3 |
| P | 0.5 | 0 | 49 | 1 | 62 | 14 | 1 |
| P | 0.75 | 0 | 49 | 1 | 61 | 14 | 1 |
| P | 1 | 0 | 49 | 1 | 26 | 14 | 1 |
| P | 1.25 | 0 | 49 | 1 | 0 | 14 | 1 |
| P | 1.5 | 0 | 49 | 1 | 0 | 14 | 1 |
| P | 2 | 0 | 49 | 0 | 0 | 14 | 0 |

Chosen, one setting for both lengths: flows and packets, margin 0.75. These are the numbers the reviewer had computed before with other code. The 40 settings of the rivals are in the report.

10-second windows, medians of 5 seeds where there are seeds:

| Method | HTTP flood windows | UDP flood windows | False alarms | per hour | Missed attack flows | Falsely flagged flows | Balanced accuracy |
|---|---|---|---|---|---|---|---|
| **Two-stage detector, version 2** | 377 of 378 | 49 of 49 | 1 | 0.1 | 14 | 12 | 0.9999 |
| Counting flows | 376 of 378 | 0 of 49 | 37 | 3.6 | 268 | 2,655 | 0.9953 |
| Counting packets | 377 of 378 | 49 of 49 | 1,135 | 110.5 | 13 | 5,514 | 0.9930 |
| Entropy, set | 2 of 378 | 49 of 49 | 99 | 9.6 |  |  |  |
| Entropy, values of the source | 378 of 378 | 49 of 49 | 2,882 | 280.6 |  |  |  |
| Isolation Forest, set | 0 of 378 | 0 of 49 | 0 | 0.0 | 100,000 | 0 | 0.5000 |
| Isolation Forest, defaults | 0 of 378 | 0 of 49 | 0 | 0.0 | 100,000 | 0 | 0.5000 |
| Autoencoder, set | 241 of 378 | 49 of 49 | 0 | 0.0 | 24,917 | 13 | 0.8754 |
| Autoencoder, 3 units and highest score | 336 of 378 | 49 of 49 | 821 | 79.9 | 5,441 | 945 | 0.9727 |

60-second windows:

| Method | HTTP flood windows | UDP flood windows | False alarms | per hour | Missed attack flows | Falsely flagged flows | Balanced accuracy |
|---|---|---|---|---|---|---|---|
| **Two-stage detector, version 2** | 63 of 64 | 14 of 14 | 4 | 0.4 | 13 | 192 | 0.9997 |
| Counting flows | 63 of 64 | 0 of 14 | 17 | 1.7 | 152 | 4,444 | 0.9936 |
| Counting packets | 63 of 64 | 14 of 14 | 100 | 9.7 | 13 | 5,545 | 0.9929 |
| Entropy, set | 0 of 64 | 14 of 14 | 10 | 1.0 |  |  |  |
| Entropy, values of the source | 64 of 64 | 14 of 14 | 378 | 36.8 |  |  |  |
| Isolation Forest, set | 0 of 64 | 0 of 14 | 0 | 0.0 | 100,000 | 0 | 0.5000 |
| Isolation Forest, defaults | 0 of 64 | 0 of 14 | 91 | 8.8 | 100,000 | 16,803 | 0.4788 |
| Autoencoder, set | 63 of 64 | 14 of 14 | 4 | 0.4 | 13 | 207 | 0.9997 |
| Autoencoder, 3 units and highest score | 63 of 64 | 14 of 14 | 181 | 17.6 | 13 | 712 | 0.9990 |

- The change of stage 2 brings the missed attack flows from 38,025 down to 14 with 10-second windows. Its price is small here: 2 of 33 normal flows to the victim are flagged. The victim has hardly any normal traffic, so this says little about a busy server.
- With 60-second windows the set autoencoder is as good as the detector: same windows, same 4 false alarms. With 10 seconds it misses a third of the HTTP flood.
- The set Isolation Forest never gives an alarm. The set entropy finds only the UDP flood.

Limits, windows, false alarms and marked flows were computed again with separate code: identical. The unset rivals give their numbers of version 1.

Reports: [settings](results/two_stage_choice_v2.json), [development day](results/two_stage_development_v2.json).

## A two-stage detector, version 1: development on 20-02 (T28, reviewed 30 December 2026)

**This is the development day, so nothing here is proof.** The detector catches every 10-second window of both floods, but raises 74 false alarms where counting flows raises 37, and its second stage leaves 38% of the attack flows unmarked.
By the plan's own test for a new network (no more false alarms than counting flows) it would fail on this day.

The rules were written and pushed before any run: [plan](detector-plan.md). Points it left open are settled in its last section. The state is tagged `detector-frozen`; the test on two more networks comes after that and has not run.

Stage 1 compares flows (F), forward packets (P) and distinct sources (S) of every target with its normal level, in doublings. Stage 2 marks the sources that cause an alert. In all, 32 settings were tried on 20-02:

| Signals | Margin | Windows in a row | 10 s: HTTP, of 378 | UDP, of 49 | False alarms | 60 s: HTTP, of 64 | UDP, of 14 | False alarms |
|---|---|---|---|---|---|---|---|---|
| **F, P** | **0** | **1** | 378 | 49 | 74 | 63 | 14 | 176 |
| F, P | 0 | 2 | 377 | 42 | 26 | 62 | 13 | 116 |
| F, P | 1 | 1 | 343 | 49 | 1 | 63 | 14 | 3 |
| F, P | 1 | 2 | 318 | 42 | 0 | 62 | 13 | 1 |
| F, P | 2 | 1 | 20 | 49 | 0 | 63 | 14 | 0 |
| F, P | 2 | 2 | 2 | 42 | 0 | 62 | 13 | 0 |
| F, P | 3 | 1 | 0 | 49 | 0 | 62 | 14 | 0 |
| F, P | 3 | 2 | 0 | 42 | 0 | 61 | 13 | 0 |
| F, P, S | 0 | 1 | 378 | 49 | 76 | 63 | 14 | 227 |
| F, P, S | 0 | 2 | 377 | 42 | 26 | 62 | 13 | 135 |
| F, P, S | 1 | 1 | 343 | 49 | 1 | 63 | 14 | 3 |
| F, P, S | 1 | 2 | 318 | 42 | 0 | 62 | 13 | 1 |
| F, P, S | 2 | 1 | 20 | 49 | 0 | 63 | 14 | 0 |
| F, P, S | 2 | 2 | 2 | 42 | 0 | 62 | 13 | 0 |
| F, P, S | 3 | 1 | 0 | 49 | 0 | 62 | 14 | 0 |
| F, P, S | 3 | 2 | 0 | 42 | 0 | 61 | 13 | 0 |
| P | 0 | 1 | 0 | 49 | 6 | 63 | 14 | 6 |
| P | 0 | 2 | 0 | 42 | 0 | 62 | 13 | 0 |
| P | 1 | 1 | 0 | 49 | 1 | 26 | 14 | 1 |
| P | 1 | 2 | 0 | 42 | 0 | 4 | 13 | 0 |
| P | 2 | 1 | 0 | 49 | 0 | 0 | 14 | 0 |
| P | 2 | 2 | 0 | 42 | 0 | 0 | 13 | 0 |
| P | 3 | 1 | 0 | 49 | 0 | 0 | 14 | 0 |
| P | 3 | 2 | 0 | 42 | 0 | 0 | 13 | 0 |
| F | 0 | 1 | 378 | 1 | 69 | 63 | 1 | 171 |
| F | 0 | 2 | 377 | 0 | 26 | 62 | 0 | 116 |
| F | 1 | 1 | 343 | 0 | 0 | 63 | 0 | 2 |
| F | 1 | 2 | 318 | 0 | 0 | 62 | 0 | 1 |
| F | 2 | 1 | 20 | 0 | 0 | 63 | 0 | 0 |
| F | 2 | 2 | 2 | 0 | 0 | 62 | 0 | 0 |
| F | 3 | 1 | 0 | 0 | 0 | 62 | 0 | 0 |
| F | 3 | 2 | 0 | 0 | 0 | 61 | 0 | 0 |

The rule: of all settings that catch 95% of the windows of both floods, the one with the fewest false alarms, on 10-second windows. That is F and P, margin 0, one window. The 60-second columns are information and chose nothing.

All methods, 10-second windows. The rivals with seeds show the median of 5 (42 to 46). Per flow: 100,000 attack and 396,063 normal flows, as in the earlier sections.

| Method | HTTP flood windows | UDP flood windows | False alarms | per hour | Missed attack flows | Falsely flagged flows | Balanced accuracy |
|---|---|---|---|---|---|---|---|
| **Two-stage detector** | 378 of 378 | 49 of 49 | 74 | 7.2 | 38,025 | 18 | 0.810 |
| Counting flows | 376 of 378 | 0 of 49 | 37 | 3.6 | 268 | 2,655 | 0.995 |
| Counting packets | 377 of 378 | 49 of 49 | 1,135 | 110.5 | 13 | 5,514 | 0.993 |
| Entropy (names no target) | 378 of 378 | 49 of 49 | 2,882 | 280.6 |  |  |  |
| Isolation Forest | 0 of 378 | 0 of 49 | 0 | 0.0 | 100,000 | 0 | 0.500 |
| Autoencoder | 336 of 378 | 49 of 49 | 821 | 79.9 | 5,441 | 945 | 0.973 |
| XGBoost, trained on 01-12 |  |  |  |  | 53,865 | 67,328 | 0.644 |
| Random Forest, trained on 01-12 |  |  |  |  | 55,338 | 68,819 | 0.628 |
| Logistic Regression, trained on 01-12 |  |  |  |  | 99,999 | 51,149 | 0.435 |

The same with 60-second windows, which the next test needs because CIC-IDS2017 has times to the minute only:

| Method | HTTP flood windows | UDP flood windows | False alarms | per hour | Missed attack flows | Falsely flagged flows | Balanced accuracy |
|---|---|---|---|---|---|---|---|
| **Two-stage detector** | 63 of 64 | 14 of 14 | 176 | 17.1 | 227 | 215 | 0.999 |
| Counting flows | 63 of 64 | 0 of 14 | 17 | 1.7 | 152 | 4,444 | 0.994 |
| Counting packets | 63 of 64 | 14 of 14 | 100 | 9.7 | 13 | 5,545 | 0.993 |
| Entropy (names no target) | 64 of 64 | 14 of 14 | 378 | 36.8 |  |  |  |
| Isolation Forest | 0 of 64 | 0 of 14 | 91 | 8.8 | 100,000 | 16,803 | 0.479 |
| Autoencoder | 63 of 64 | 14 of 14 | 181 | 17.6 | 13 | 712 | 0.999 |

- **The choice is close to an edge.** With margin 1 there is 1 false alarm instead of 74, but 343 of 378 HTTP windows (91%) instead of all. The plan asks for 95%, so margin 0 won.
- **With 60-second windows the chosen setting is a poor one:** 176 false alarms against 17 for counting flows, about ten times as many. Margin 2 would catch the same 63 of 64 and 14 of 14 windows with none. The setting was chosen on 10-second windows and is used for both lengths, so it stays. The next test on CIC-IDS2017 uses 60 seconds, so this may well decide it.
- **The flow limit is very low for a quiet address.** The highest calm level was only 0.11 doublings, so about 56 flows in 10 seconds are enough. The plan says a quiet address needs far more than the network's level (684 flows). With margin 0 that is not so for flows. It does hold for packets (about 8,600 against 1,532).
- **Stage 2 stops too early at 10 seconds.** It marks sources only until the rest is at or below normal plus the network's level, so up to 686 flows a window to the victim stay unmarked. The HTTP flood has about 1,500. With 60 seconds that rest hardly matters: 227 missed flows instead of 38,025.
- **Stage 2 also has a good side:** for 68 of the 74 false alarms it marks nobody, so few normal flows are flagged (18).
- **With 10-second windows both floods need both signals.** F alone misses the UDP flood, P alone the HTTP flood. With 60 seconds P alone catches both. S never helped: it only added false alarms.
- **The Isolation Forest catches nothing.** It cannot score a value beyond what it was fitted on much higher than one at the edge, and the cut-off is the highest calm score. The autoencoder depends on its seed: 6 to 822 false alarms with 10-second windows.
- **Entropy catches everything because it is nearly always in alarm:** 2,882 of about 3,700 windows are false. Its margin of 0.01 comes from a paper with 1-second windows of a much larger network.
- First alert: 6 seconds after the first flow of the HTTP flood, 123 seconds after that of the UDP flood, whose flows last about two minutes and are counted when they end.

Checks: both counting rules give the windows and false alarms of the packets experiment and the per-flow answers of the context experiment. The three models give their earlier numbers. Limits, windows, false alarms and marked flows of the detector were computed again with separate code: identical.
Of the new files only columns, times and unreadable rows were read: 1,448,366 flows and 17,382,940 packets, all with a readable time and both addresses ([check](results/new_networks_check.json)).

Reports: [settings](results/two_stage_choice.json), [development day](results/two_stage_development.json). 95% ranges are in the second one.

## A faster way out of the scorer (phase 2, reviewed 29 December 2026)

**Letting Spark's tasks write the results themselves is no clear gain on its own. Together with bigger batches it is 1.4 times as fast with 4 threads, and slower with one.** This improves the system, not the algorithm: the model and every answer stay the same.

The speed test above found 0.5 to 0.6 s in every batch of 20,000 flows that threads cannot share, because every result goes to one Python process. Here each task writes its results to a second Kafka topic instead.
600,000 recorded 03-11 flows wait in Kafka; how many a second are scored? Random Forest, as many partitions as threads, first batch left out, 3 runs each in shuffled order:

| Variant | 4 threads, 3 runs | Middle | Against V0 | 1 thread, middle | Against V0 | Verdict (4 threads) |
|---|---|---|---|---|---|---|
| V0: today, results collected in Python, batches of 20,000 | 20,269 / 17,978 / 18,497 | 18,497 | 1 | 14,987 | 1 | |
| V1: tasks write the results, 20,000 | 17,105 / 19,514 / 20,323 | 19,514 | 1.06 | 11,186 | 0.75 | no clear gain |
| V2: V0 with 50,000 | 22,056 / 23,288 / 20,702 | 22,056 | 1.19 | 16,304 | 1.09 | no clear gain |
| **V3: V1 with 50,000** | 24,709 / 26,052 / 26,979 | **26,052** | **1.41** | 11,772 | 0.79 | **faster** |

![Four ways out of the scorer](figures/fast_score.png)

"Faster" was fixed before the run: at 4 threads at least 1.25 times V0, and the slowest run above V0's fastest.

- **Correct first:** 31 runs, 15.1 million flows sent. None lost, none scored twice except in the crash test, and no prediction differs from the batch.
- **What improved:** with 4 threads the time outside Spark's tasks falls from 0.61 s per 20,000 flows (V0) to 0.28 s (V1), 0.45 s (V2) and 0.13 s (V3).
- **What got worse:** the tasks now have more to do, because they write every result as text to Kafka. With 4 threads they need 0.74 s per 20,000 flows instead of 0.47 s, which eats most of V1's gain. One thread has nobody to share this with, so V1 and V3 lose there.
- **About half of the 1.41 comes from bigger batches, which need no new design.** With the same batches of 50,000, V3 is 1.18 times as fast as V2, and its slowest run beats V2's fastest. With 20,000 the new way out brings 1.06 (V1 against V0) and the runs overlap. Calculated after the run; it does not decide.
- **Part of today's cost is Python work after the collecting:** 0.17 s of V0's 0.61 s, and some of it is the speed test's own bookkeeping, not the demo's work. If it took no time, V0 would reach 22,064 flows a second and V2 27,172, about as fast as V3.
  So V3 beats today's program, but this does not show that collecting in Python must be slow. A leaner Python part was not built or tested. This line was planned before the run and does not decide.
- **Warm-up:** leaving out the first batch leaves out more warm-up for batches of 50,000. Counted from flow 100,000 on, V3 is 1.30 times as fast as V0, V2 1.06 and V1 1.02.
- **The end points differ.** V0 and V2: the result is in the Python process. V1 and V3: Kafka has stored it, by Kafka's clock. A simple reader running at the same time had the last result at most 0.04 s later, so its speed is practically the same. It shared the 4 cores, which counts against V1 and V3.
- **V1 and V3 deliver less:** flow ID, prediction and send time. The live page also shows the source address and the truth.

**In normal use nothing is lost.** At the demo's 200 flows a second (1 partition, 2 minutes, first 30 s left out, 3 runs) half of the flows are scored within 0.67 s with V3 and 0.72 s with V0; the reader has them after 0.69 s.
At this rate a batch holds about 200 flows, so the batch limit plays no part.

**Crash:** V3 with a checkpoint, killed once after 341,634 results: 0 of 600,000 flows lost, 41,634 results repeated, all with the same prediction and removable by flow ID. A crash can repeat at most one batch. No result came for 24 seconds. One run.

V0 is close to the earlier speed test: 14,987 and 18,497 now, 14,489 and 18,083 then. The live demo keeps V0, because its page needs the results in Python and it runs at 200 flows a second.
One laptop, one model, one kind of message. The reviewer recomputed the runs and repeated V3 once: again no flow lost and no prediction different. That run reached 34,014 flows a second, so speeds differ between sessions and only the
ratios measured side by side count.

Report: [faster scorer](results/fast_test.json).

## Live demo (reviewed 23 December 2026)

One run on 23 December 2026 from a clean start: 5,000 recorded 03-11 flows (seed 42) sent to Kafka at 200
per second and scored by the Logistic Regression model trained on 01-12.

| Sent | Scored | Wrong | Median latency | Maximum latency |
|---|---|---|---|---|
| 5,000 | 5,000 | 4 (2 missed attacks, 2 false alarms) | 0.88 s | 2.88 s |

Latency runs from sending a flow to having its prediction. Spark collects flows for up to a second before
scoring, so most of the median is waiting. The slowest flows were in the first batches, while Spark warmed
up. This is one demo run, not a throughput test, and the model was chosen using this same day.

### Live page (accepted 24 December 2026 from the log and code; the reviewer has not run the page)

The same replay from a clean start with the page open, 23 December 2026: 5,000 scored, the same 4 wrong, median
latency 1.24 s, maximum 4.92 s. Latency varies between runs on this laptop. In six alternating runs the median
was 0.84 to 1.26 s without the page and 1.15 to 1.49 s with it. The ranges overlap, so three runs each cannot
show whether the page adds delay.

The page also shows a simulated block list: the source address of every flagged flow. **It is not evidence that
blocking works.** In the run above it held four addresses: the attacker (4,539 flagged flows), the victim (5), because some
attack flows are recorded from the victim's side, and two harmless machines (1 false alarm each). Blocking everything on
it would have cut off the victim.

## Crash test (reviewed 25 December 2026)

What happens to the flows if the scorer dies? The 5,000 recorded flows of the live demo (seed 42) are replayed at 30 per second and the
scorer's container is killed with `docker kill` after about 1,000, 2,500 and 4,000 of them, then started again. Every flow carries
its own ID, and the scorer writes each scored flow to a file, so every flow can be traced.

| Run, 5,000 flows sent, 3 kills | Scored | Lost | Scored twice | Lost, repeats removed | Scored twice, repeats removed |
|---|---|---|---|---|---|
| Fixed checkpoint, killed at any moment | 5,000 | 0 | 0 | 0 | 0 |
| Fixed checkpoint, killed at the worst moment | 5,000 | 0 | 230 | 0 | 0 |
| No fixed checkpoint, the scorer as the demo starts it | 2,712 | 2,288 | 0 | 2,288 | 0 |

- **With a fixed checkpoint nothing is lost.** Kafka keeps the flows, and Spark's checkpoint remembers how far it had read. The price is
  delay: flows sent during a restart waited up to 36 seconds. A restart took 31 to 36 seconds, including the first catch-up batch.
- **Repeats are real, and handled.** Spark marks a batch as done only after it has been saved. A kill between the two makes it score that
  batch again. In the second run the scorer was made to wait 2 seconds in that gap, so that each kill hit it. All 230 repeats got the
  same prediction, and counting each flow ID once removes them.
  They also happen without that wait: a practice run (1,500 flows, one kill, on a busy laptop, killed right after a batch was saved) scored
  167 flows twice.
- **Without a fixed checkpoint 46% of the flows are gone, and nothing says so.** A restarted scorer begins with whatever arrives next. It made
  the same 4 mistakes as the complete runs, so the error count does not show the loss. How much is lost depends on the speed: here about
  25 seconds of traffic per kill.
- **Limits:** only the scorer was killed, not Kafka or the laptop. One broker, one partition, one run each. After a restart the live page
  counts from zero.

Full report: [crash test](results/crash_test.json).

## Live per-target alert (reviewed 25 December 2026)

The rule from "Counting flows per target" now runs on the stream, with its own live page and no model. Every raw 20-02 flow of the start of
the HTTP flood is replayed at the speed it was recorded. The limit and the calm levels were computed offline and are loaded from a file.

| Run at real speed | Flows | Spark's counts against the offline run | First alert after the first attack flow | Result after a window's end, median / largest |
|---|---|---|---|---|
| Demo, 10:12 to 10:16 | 72,081 | all 13,813 equal, same 12 alerts | 23.0 s | 7.0 / 11.1 s |
| Test, 10:10 to 10:20 | 197,479 | all 34,743 equal, same 37 alerts | 23.7 s | 6.9 / 19.8 s |
| The same test repeated | 197,479 | all 34,743 equal, same 37 alerts | 22.4 s | 6.4 / 6.8 s |

- **When the alert comes.** The first attack flow is at 10:13:54, the first flagged window is 10:14:00 to 10:14:10, and the alert is up at
  10:14:16 or 10:14:17. Offline the rule needs 16 s, the end of that window. Live adds 6 to 8 s: 5 s in which Spark waits for late flows (the
  watermark), the rest for later data to arrive and the next batch to run.
- **Does Spark keep up?** It counted every flow, at about 330 a second, but not always on time: in two of the three runs, the
  demo among them, some result took over 10 s. The worst came 19.8 s after its window ended. That includes the normal 5 s wait and time in which the replay
  itself was behind, up to 7.6 s in that run. The repeat had no such delay, so the likely cause is other work on the laptop, but one clean run does not prove it. This is not a throughput test: faster input was not tried.
- **It missed the UDP flood of the same afternoon completely,** 0 of 56 windows, and the page says so.
- One of the 37 alerts is false: 169.254.169.254, an internal service address, as in the offline run.
- **Equal counts show that streaming changes nothing, not that the rule is right.** Both sides use the same counting function and the same file.
  The flows arrive in time order, so the wait for late flows was never put to work.
- The times are a best case. A flow is sent at its start time, but a real flow recorder reports it only once it ends.

Reports: [demo](results/live_alert_demo.json), [test](results/live_alert_test.json), [repeat](results/live_alert_test_repeat.json).

## Run it

### Show it

With the image built, the models trained and the replay files made (steps 1 to 6 below, once), the complete live system needs one command, on Windows, in the project folder:

```
python demo.py --check
python demo.py
```

The first only checks and names every problem in one sentence. The second starts everything, opens each page in the browser and waits for Enter before each part:

1. **Detection and response:** 20,000 recorded flows of the unseen day at 200 a second, with class, risk level and simulated response, about 2 minutes.
2. **The two-stage detector and a flood of web requests:** 10 minutes of recorded traffic from the other network at real speed. The flood starts almost 4 minutes in.

Before each Enter the window says what will happen and what to look at. `--part 1` or `--part 2` shows only one. Two more parts start only when asked for:

- `--part 3`: the same detector and the UDP flood, 13:13:30 to 13:18:00. The alert comes about 3 minutes in.
- `--part old`: the older rule that only counts flows, 4 minutes. It needs `src/prepare_alert.py` once.

 Ctrl+C or the normal end stops what the demo started and nothing else; Docker Desktop stays open. After a crash, just start it again.
Everything below also works by hand. `python demo.py --help` lists what the command leaves out: training, Hadoop and the speed test.

**Tested with the two-stage detector (T31, reviewed, 1 January 2027).** `python src/demo_test.py` ran eight steps, about 50 minutes, and sent Enter from a script.

| Step | Command to ready page | Result |
|---|---|---|
| Start 1, Docker Desktop closed before | 110 s | parts 1 and 2 to the end |
| Start 2, Docker open | 105 s | killed 40 s into the first replay, as in a crash; two containers left behind |
| Start 3, straight after that crash | 109 s | parts 1 and 2 to the end |
| Ctrl+C while the scorer starts | | nothing left, after 3.8 s |
| Ctrl+C in the replay of part 1 | 97 s | nothing left, after 2.0 s |
| Ctrl+C in part 2, just after the alert | 31 s | nothing left, after 1.6 s |
| `--part 3` | 32 s | to the end |
| `--part old` | 23 s | to the end |

- **Part 2, both times:** the same counts, 36 alerts and 357 marked senders as offline and as in the section on the live version. The alert came 22.9 and 22.7 s after the first attack flow.
- **Part 3:** 27 windows, 7 alerts and 19 marked senders, all as offline. The alert came 130.0 s after the first attack flow.
- **Part 1, both times:** 34 missed attacks and 68 false alarms, every class, risk and response as before. Part old: 12 alerts, as before.
- A Kafka that ran before kept running. All containers together used at most 3.9 GB.
- After this test only the wording on the two pages changed: three labels of part 1, and the sentence shown when a flood falls below the limit. That was checked in the browser with stand-in numbers, not with another full run.

**New look of the pages (T32, 2 January 2027, waiting for review).** Only the pages and the PowerShell text changed. Detector, scoring and the numbers sent to the pages are the same.

- Each page opens with one coloured band and one panel. Everything else waits behind tabs (click, or keys 1 to 6). No warning or limit of the results was dropped; each stands in the panel of the number it belongs to.
- The band stays visible on every tab and turns red at a flood. The page never switches tabs by itself.
- The look is light on every laptop. Before, it followed the dark mode of Windows.
- Run again at real speed with `python src/demo_test.py --steps after_kill part_3 old --report data/demo/design_test.json` (sample seed 42): all three ended normally, every live count and alert equals offline, part 1 again with 34 missed attacks and 68 false alarms. Alerts after 23.4 s (part 2), 129.9 s (part 3) and 25.8 s (old rule). Docker starts and Ctrl+C were not tested again, because demo.py changed only in its text.

Report: [demo test](results/demo_test_two_stage.json).

**First test, before the two-stage detector (28 December 2026).** `python src/demo_test.py` started it three times in a row and sent Enter from a script; nobody helped.

| Start | Command to ready page | Then |
|---|---|---|
| Docker Desktop closed before | 197 s | both parts to the end |
| Docker open | 89 s | killed 40 s into the first replay, as in a crash |
| Straight after that crash | 77 s | both parts to the end |

- **With Docker closed, start several minutes early**, or open Docker Desktop well before. Only that start was slow: Docker and Kafka took 52 s of the 197 s, and after that the scorer needed 145 s instead of about 70. The cause
  is not known. The demo warned then that Windows was short of memory, but that alone does not explain it.
- Closing the lid or pressing the power button still sends the laptop to sleep. Once part 2 has begun, do not reload the page of part 1: its scorer has stopped.
- In both full runs all 20,000 flows were scored once: 34 missed attacks and 68 false alarms, the same class, risk and simulated response for every flow as offline, and the same totals as in "Risk levels and simulated
  response". Part 2 gave the same 12 alerts as offline, the first 22.7 and 22.6 s after the first attack flow.
- The first replayed flow was scored 2 to 3 s after Enter. Half of all flows were scored within 1.79 s in the first full run and 1.13 s in the second, the slowest after 5.5 and 3.3 s.
- Before each replay 2,000 recorded flows warm Spark up. They are counted nowhere, and the page says so.
- Ctrl+C during the start and during a replay removed everything the demo had started. A Kafka that ran before kept running.

Report: [demo test](results/demo_test.json).

### Step by step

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

   For the different network, put the three CSE-CIC-IDS2018 files (names in [dataset.md](dataset.md)) in
   `data/raw_ids2018/20-02`, `21-02` and `22-02`, then:

   ```
   docker compose run --rm spark python src/prepare_ids2018.py
   docker compose run --rm spark python src/compare_networks.py
   docker compose run --rm spark python src/new_network.py
   docker compose run --rm spark python src/check_labels.py
   docker compose run --rm spark python src/check_reversed.py
   docker compose run --rm spark python src/adapt_network.py
   docker compose run --rm spark python src/watch_crowd.py
   docker compose run --rm spark python src/compare_rules.py
   docker compose run --rm spark python src/watch_packets.py
   ```

   Traffic per target as extra columns, about 40 minutes (needs the scores of `src/local_cutoff.py` and the report of `src/watch_packets.py`):

   ```
   docker compose run --rm --no-deps spark python src/context_features.py windows --day 01-12
   docker compose run --rm --no-deps spark python src/context_features.py windows --day 03-11
   docker compose run --rm --no-deps spark python src/context_features.py windows --day 20-02
   docker compose run --rm --no-deps spark python src/context_features.py join --day 01-12
   docker compose run --rm --no-deps spark python src/context_features.py join --day 03-11
   docker compose run --rm --no-deps spark python src/context_features.py join --day 20-02
   docker compose run --rm --no-deps spark python src/context_features.py train
   docker compose run --rm --no-deps spark python src/context_features.py score
   docker compose run --rm --no-deps spark python src/context_features.py rules
   docker compose run --rm --no-deps spark python src/context_features.py evaluate
   ```

   The two-stage detector on its development day (needs the steps above and the reports of `src/watch_packets.py` and `src/local_cutoff.py`; `check` also needs the new files, see the [plan](detector-plan.md)):

   ```
   docker compose run --rm --no-deps spark python src/two_stage.py check
   docker compose run --rm --no-deps spark python src/two_stage.py count
   docker compose run --rm --no-deps spark python src/two_stage.py choose
   docker compose run --rm --no-deps spark python src/two_stage.py develop
   ```

   This is version 2 and takes about 15 minutes. For version 1 check out the tag `detector-frozen` first.
   The test on CIC-IDS2017 and BOUN is `src/two_stage.py test`. It refuses to run without the tag `detector-frozen-2` and while its report exists.

   What its parts contribute, the window lengths, and the check of its false alarms (the saved tables of the test are needed):

   ```
   docker compose run --rm --no-deps spark python src/detector_parts.py parts
   docker compose run --rm --no-deps spark python src/detector_parts.py count
   docker compose run --rm --no-deps spark python src/detector_parts.py lengths
   docker compose run --rm --no-deps spark python src/check_replies.py
   ```

   The paper's own experiment, its figures and the system configuration (the last line runs on Windows):

   ```
   docker compose run --rm spark python src/paper_models.py
   docker compose run --rm spark python src/explain_port.py
   docker compose run --rm spark python src/paper_figures.py
   python src/system_config.py
   ```

   With and without Kafka and Spark (the last three lines run on Windows; keep Kafka stopped and nothing else open while the training is timed):

   ```
   docker compose run --rm spark python src/prepare_comparison.py
   docker compose run --rm spark python src/training_times.py
   docker compose run --rm spark python src/explain_k_means.py
   docker compose up -d --wait kafka
   python src/stream_vs_batch.py
   python src/comparison_tables.py
   ```

   Attack types, risk levels and the simulated response (the last line runs on Windows):

   ```
   docker compose run --rm spark python src/train_types.py
   docker compose run --rm spark python src/risk_levels.py
   docker compose up -d --wait kafka
   python src/response_test.py
   ```

   Hadoop storage (stop Kafka first, memory is short; the data stays in Docker volumes after the last line):

   ```
   docker compose up -d --wait namenode datanode
   docker compose run --rm spark python src/hdfs_storage.py store
   docker compose run --rm spark python src/hdfs_storage.py read
   docker compose run --rm spark python src/hdfs_storage.py train
   docker compose run --rm spark python src/hdfs_storage.py one-thread
   docker compose restart namenode datanode
   docker compose up -d --wait namenode datanode
   docker compose run --rm spark python src/hdfs_storage.py reload
   docker compose stop namenode datanode
   ```

   While it runs, <http://localhost:9870> shows its status page.

   Speed test, about three hours (the third and fourth lines run on Windows; plug the laptop in and leave it alone):

   ```
   docker compose up -d --wait kafka
   docker compose run --rm spark python src/speed_tools.py prepare
   python src/speed_test.py
   python src/speed_test.py --steps extra
   docker compose run --rm --no-deps spark python src/speed_figures.py
   ```

   Faster scorer, about an hour (needs the first two lines above; the first line here runs on Windows, plugged in and left alone):

   ```
   python src/fast_test.py
   docker compose run --rm --no-deps spark python src/fast_score.py figure
   ```

4. Run the live demo:

   ```
   docker compose up -d --wait kafka
   docker compose run --rm -p 127.0.0.1:8050:8050 spark python src/stream_score.py
   ```

   It scores a day the model never trained on. Open <http://localhost:8050> for the live page, which needs no
   internet. When the terminal prints `READY`, open a second terminal:

   ```
   docker compose run --rm spark python src/replay.py --rate 200 --rows 5000
   ```

   The scorer prints a summary and stops 60 seconds after the last flow. The page
   keeps its last numbers until you reload it. If the page fails, the terminal shows the same scores; without the
   `-p` part the demo runs in the terminal only. Stop Kafka afterwards with `docker compose down`.

   To show risk levels and the simulated response on the page as well, start the scorer with the paper's Random Forest:

   ```
   docker compose run --rm -p 127.0.0.1:8050:8050 spark python src/stream_score.py --model data/models/paper/unseen_day/random_forest --response data/models/response
   ```

5. Run the live per-target alert. This needs the 20-02 file of CSE-CIC-IDS2018:

   ```
   docker compose up -d --wait kafka
   docker compose run --rm spark python src/prepare_alert.py
   docker compose run --rm -p 127.0.0.1:8050:8050 spark python src/live_alert.py
   ```

   The second line is needed once. Open <http://localhost:8050>, wait for `READY`, then in a second terminal:

   ```
   docker compose run --rm spark python src/replay_crowd.py
   ```

   It replays 10:12 to 10:16 in 4 minutes; the alert appears after about 2 minutes and 17 seconds. For the full test add
   `--start 10:10 --end 10:20`. Start `live_alert.py` again before each replay.

6. Run the two-stage detector live. This needs the tables of `src/two_stage.py count`. Same page address, so stop the alert of step 5 first:

   ```
   docker compose up -d --wait kafka
   docker compose run --rm --no-deps spark python src/two_stage_replay.py --prepare
   docker compose run --rm -p 127.0.0.1:8050:8050 spark python src/two_stage_live.py --flood http
   ```

   The second line is needed once. Wait for `READY`, then in a second terminal:

   ```
   docker compose run --rm spark python src/two_stage_replay.py --flood http
   ```

   It takes 10 minutes; the alert appears after about 4 minutes and 17 seconds. `--flood udp` in both commands replays the other flood. `--speed 10` is a quick check, but then the delays mean nothing.

**No dataset?** The unit tests use small made-up rows:

```
docker compose run --rm spark python -m unittest discover -s tests
```

## Repository

| Path | Contents |
|---|---|
| `demo.py` | The complete live system with one command. Runs on Windows |
| `src/demo_test.py` | Starts it three times in a row, once with Docker closed and once after a crash, and compares every count. Runs on Windows |
| `src/prepare_data.py` | Cleans the CSVs, samples each attack type, saves Parquet |
| `src/check_prepared.py` | Checks the prepared data for gaps and unreadable times |
| `src/train.py` | Trains and evaluates the models with a time-based split |
| `src/paper_models.py` | The paper's experiment: its 20 features and six models, with and without the port |
| `src/explain_port.py` | Shows what the destination port does to the false alarms (diagnosis only) |
| `src/paper_figures.py` | Draws our Fig. 4 and Fig. 5 and writes the comparison with the paper |
| `src/prepare_comparison.py` | The shared rows for the comparison with and without Kafka and Spark, and the batch predictions |
| `src/training_times.py` | Trains the six models with Spark and with scikit-learn, and times both |
| `src/stream_vs_batch.py` | Sends the same flows through Kafka to each model and compares every prediction with the batch. Runs on Windows |
| `src/explain_k_means.py` | Shows that the K-Means result depends on its random start (diagnosis only) |
| `src/comparison_tables.py` | Writes all tables of that comparison to docs/with-without.md |
| `src/train_types.py` | Trains the model that names the attack type and sets the cut-off for "unknown", on day 01-12 only |
| `src/respond.py` | The rules for class, risk and simulated response, used by the batch and the stream |
| `src/risk_levels.py` | Class and risk of all 03-11 flows in one batch |
| `src/response_test.py` | Live replay with the response: time to block, flows stopped, comparison with offline. Runs on Windows |
| `src/hdfs_storage.py` | Copies the prepared data to Hadoop (HDFS), trains the six models from there and from local files, and compares every prediction |
| `src/speed_test.py` | Speed, waiting flows and scaling with threads: starts every run and applies the rule. Runs on Windows |
| `src/speed_tools.py` | Its parts inside the container: prepares and sends the flows, counts the waiting ones, evaluates a run |
| `src/speed_figures.py` | Draws the two charts of the speed test |
| `src/context_features.py` | Phase 2: counts the traffic per target on the raw files, gives it to two models as extra columns, and compares them with counting alone |
| `src/two_stage.py` | The two-stage detector and its rivals: readers, all settings, development day, and the single test run |
| `src/detector_parts.py` | The detector with one part taken out at a time, and with five window lengths |
| `src/check_replies.py` | What the false alarms on CIC-IDS2017 are, from the raw file |
| `src/two_stage_live.py`, `src/two_stage_live.html` | The detector on the stream, its page, and the comparison with the offline run |
| `src/two_stage_replay.py` | Takes two stretches of 20-02 out of the raw file and sends them to Kafka, each flow at its end |
| `src/fast_test.py` | Phase 2: times four ways of getting the results out of Spark, their delay and a crash. Runs on Windows |
| `src/fast_score.py` | Its parts inside the container: the scorer whose tasks write the results, a reader, the evaluation and the chart |
| `src/system_config.py` | Writes the machine and software versions to docs/system-config.md |
| `src/check_repeat.py` | Trains the same models several times to see whether the counts move; `--paper` does it in the paper's setup |
| `src/cutoffs.py` | Compares the models at equal false positive rates (diagnosis only) |
| `src/prepare_ids2018.py` | Brings the other network's CSVs into the same columns |
| `src/compare_networks.py` | Checks units and benign medians across both datasets, before scoring |
| `src/new_network.py` | Tests the models on the other network |
| `src/check_labels.py` | Checks whether the other network's benign flows are really benign |
| `src/check_reversed.py` | Looks for attack connections recorded in reverse, before scoring |
| `src/adapt_network.py` | Trains with one day of the other network: before, after and control. If memory runs out, repeat it with `--reuse-models --driver-memory 3g` |
| `src/watch_crowd.py` | Counts flows per target address in 10-second windows and flags unusual jumps, no model |
| `src/compare_rules.py` | What each part of that rule does alone, a diagnosis made after scoring |
| `src/watch_packets.py` | Phase 2: counts packets as well as flows per target, for two ways of dating a flow, and builds the table of which method catches which attack |
| `src/explain_scores.py` | Checks why the scores are high: repeated flows, simple rules, one attack at a time |
| `src/explain_false_alarms.py` | Checks why Random Forest raises more false alarms on the unseen day |
| `src/replay.py` | Sends held-out flows to Kafka at a fixed rate |
| `src/check_addresses.py` | Checks how far one IP address separates the classes |
| `src/stream_score.py` | Scores flows live and reports latency. With `--checkpoint` and `--ledger` it survives a crash |
| `src/ledger.py` | The file in which the scorer notes every scored flow |
| `src/crash_test.py` | Kills the scorer during a replay and accounts for every flow. Runs on Windows with plain Python, after `docker compose up -d --wait kafka` |
| `src/prepare_alert.py` | Saves the limit, the calm levels and the flows to replay for the live alert |
| `src/live_alert.py`, `src/alert.html` | Counts flows per target on the stream, raises the alert on its own page and compares with the offline run |
| `src/replay_crowd.py` | Sends the raw 20-02 flows to Kafka at their recorded times |
| `src/dashboard.py`, `src/dashboard.html` | Live page and simulated block list, started by the scorer |
| `src/detector.py` | Phase 2: columns, preparation, models, cut-offs and the verdict, shared by the next two |
| `src/search_detector.py` | Compares 224 detectors on 01-12 alone and names the winner |
| `src/final_detector.py` | Tests the winner against the paper's six models, 5 seeds each, and moves it to Spark |
| `src/local_cutoff.py` | Sets the cut-off of the same models again from local normal traffic, on 03-11 and on the other network |
| `src/check_env.py`, `src/check_kafka.py` | Environment and Kafka checks |
| `tests/` | Unit tests and a made-up data generator |
| `docs/results/` | Reports written by the scripts, with command, seed and date |
| `docs/architecture.md` | Design and evaluation decisions |
| `docs/dataset.md` | Dataset source, size and quirks |
| `docs/paper-notes.md` | Problems found in the base paper |
| `docs/tasks.md` | Plan and finished tasks |

The dataset, trained models and the paper's PDF are not in the repository.

## References

- J. Ahmad et al., "DDoS Attacks Detection and Prevention on Real-Time Streaming Data
  Using Machine Learning Methods With Kafka and Apache Spark," *IEEE Access*, vol. 14,
  2026. [doi:10.1109/ACCESS.2026.3696041](https://doi.org/10.1109/ACCESS.2026.3696041)
- I. Sharafaldin, A. H. Lashkari, S. Hakak and A. A. Ghorbani, "Developing Realistic
  Distributed Denial of Service (DDoS) Attack Dataset and Taxonomy," *IEEE ICCST*, 2019.
- CSE-CIC-IDS2018, Communications Security Establishment and Canadian Institute for Cybersecurity:
  [dataset page](https://www.unb.ca/cic/datasets/ids-2018.html).
- L. Liu, G. Engelen, T. Lynar, D. Essam and W. Joosen, "Error Prevalence in NIDS datasets: A Case Study on
  CIC-IDS-2017 and CSE-CIC-IDS-2018," *IEEE CNS*, 2022, pp. 254-262.
  [doi:10.1109/CNS56114.2022.9947235](https://doi.org/10.1109/CNS56114.2022.9947235)
- Flow counts: [arXiv:2306.17190](https://arxiv.org/abs/2306.17190), Table III.
