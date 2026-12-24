# Progress

## 2026-12-22 (set up from the Claude chat)
- Folder, Docker Compose, Dockerfile and docs created.
- src/prepare_data.py is a draft: it ran on a few hundred synthetic rows only. Review it.
- Dataset not downloaded; registration form not submitted.

## 2026-12-22 (Claude Code, first session)
- T0 done: `docker run --rm hello-world` works (Docker Engine 29.10.2).
- T2 done: `docker compose build`, then
  `docker compose run --rm spark python src/check_env.py` printed PASS.
  Spark 3.5.4, Java 17.0.21.1, numpy 1.26.4, 8 cores. The script has no randomness, so no seed.
- Added numpy to requirements.txt: `pyspark.ml` needs it and pyspark does not install it.
- T1 is blocked on the owner: the dataset form is not submitted. T3 and T4 wait on it.

Problems found then were fixed in the next session.

## 2026-12-22 (Claude Code, second session)
T1: 01-12 is downloading (the chat runs it). 03-11 failed with HTTP 504; see handoff.md.

Fixed:
- Kafka: containers use `kafka:9092`, Windows uses `localhost:29092`. The Spark-Kafka connector
  is in the image. `python src/check_kafka.py` sent and streamed back 20 of 20 messages.
- prepare_data.py: `--days 01-12` runs one day; counts go to docs/processed_counts.csv; blank
  labels are counted and dropped instead of crashing the run.
- Spark's default for preparation is now 3 GB, not 5. Windows had about 6 GB free when checked.
  Not yet proven on the real data; raise it with `--driver-memory` if it runs out.

Written, tested on made-up rows only (T4 and T5 stay open until they run on real data):
- src/train.py: both models against "always attack", split by time within each attack type.
  `--test-day 03-11` does the T9 unseen-day test; `--ports` adds the port columns.
- src/replay.py and src/stream_score.py: from a clean broker, 1,500 of 1,500 flows were scored
  live at 100 per second. Scores and latency from this run are not results.
- 4 tests pass: `docker compose run --rm spark python -m unittest discover -s tests`

The chat rechecked the paper's Table 4 from the page image; paper-notes.md stands.

Next: T3 on 01-12 once the chat confirms it is extracted, then T4, then T5 with the real model.

## 2026-12-22 (Claude chat, afternoon)
- T1 done. Both archives downloaded; every CSV passed the zip checksum.
  01-12: 11 CSVs, 22.3 GB. 03-11: 7 CSVs, 8.7 GB.
- The chat reran the 4 unit tests: all pass.
- README rewritten and the repository set up on GitHub.

Next: T3 on both days, then T4 on 01-12, then review in the chat before going further.

## 2026-12-23 (Claude Code, third session)
T3 done on real data, Kafka stopped, default 3 GB driver. No memory failure.
- `docker compose run --rm spark python src/prepare_data.py --days 01-12` (seed 42): 21 min 6 s.
  50,063,112 flows read, 1,156,953 kept.
- The same with `--days 03-11`: 7 min 33 s. 20,364,525 flows read, 657,874 kept.
- Counts per attack: docs/processed_counts.csv. Its run_date is 2026-12-22 because the
  container's clock is UTC; it was after midnight in India.
- Checks: rows read equal the CSV line counts minus headers on both days. All benign flows kept, no
  blank labels. `src/check_prepared.py`: no unreadable timestamps; only the two rate columns have gaps.
- Inbound is 1 for nearly every attack flow but for only 17% (01-12) and 20% (03-11) of benign
  flows. It gives the label away, so leaving it out of the features was right.
- 5 unit tests pass.

T4 done on real data, day 01-12, seed 42, default 4 GB driver. PRELIMINARY until the chat reviews it.
Train: 770,060 attack and 39,804 benign flows. Test: 330,030 and 17,059. Each run took about 3.5 min.
Reports are dated 2026-12-22 (UTC clock).

| Run | Model | Benign recall | FPR | Attack precision | Attack recall | F1 | WebDDoS recall |
|---|---|---|---|---|---|---|---|
| both | Always attack | 0 | 1 | 0.9509 | 1 | 0.9748 | 1 |
| `src/train.py --day 01-12` | Logistic Regression | 0.9988 | 0.0012 | 0.9999 | 0.9976 | 0.9988 | 0 |
| | Random Forest | 0.9999 | 0.0001 | 1.0000 | 0.9996 | 0.9998 | 0.7348 |
| the same with `--ports` | Logistic Regression | 0.9989 | 0.0011 | 0.9999 | 0.9985 | 0.9992 | 0 |
| | Random Forest | 0.9999 | 0.0001 | 1.0000 | 0.9998 | 0.9999 | 0.7273 |

Precision and F1 depend on the sampling. Do not put these scores on a slide without the following:
- Ports: almost no difference, so they are not what drives the scores.
- Top Random Forest features without ports: fwd_packet_length_min 0.119, bwd_packets_s 0.100,
  bwd_header_length 0.076, min_packet_length 0.066, fwd_packet_length_mean 0.060. With ports,
  destination_port is third (0.095).
- `python src/explain_scores.py` (seed 42, about 3 min): 74.8% of test attack flows repeat a training
  flow exactly. On the rest only, Random Forest still gets attack recall 0.9988, FPR 0.0001.
  88% of those flows are NTP, TFTP, UDP and SSDP. Logistic Regression drops on DNS: 0.986 to 0.926.
- The same script: the single rule min_packet_length > 56.5 gets benign recall 0.9798 and
  catches at least 98% of nine attack types, but no Syn, UDPLag or WebDDoS. So most of the task is easy here.
  Why both models still score at least 0.999 on Syn and UDPLag is not explained yet.
- WebDDoS is the real weakness, and with 132 test flows its recall is uncertain.
- Same day and same attack types on both sides: this does not show the models work on new traffic.

Next: the chat reviews T4. T5 and T9 have not been started.

## 2026-12-23 (Claude Code, fourth session)
The chat's starred checks are in `src/explain_scores.py --part attacks` (seed 42, under 2 min) and all
match its figures. Against benign only, tested on the latest 30% of 01-12: Syn depth 2 recall 0.9991,
FPR 0; UDPLag depth 2 recall 0.997, FPR 0.081; WebDDoS depth 3 recall 1.00, FPR 0.009. Median initial
forward window: Syn 5840 on both days, benign 253 and 256. UDPLag: 87% TCP on 01-12, 91% UDP on 03-11.

T9 done, PRELIMINARY until the chat reviews it. Seed 42, 4 GB driver, no ports. The code was committed
(5043471) before the run and nothing was changed after seeing the scores. First, a rerun of T4 with the new
code gave exactly the committed T4 scores.
Train: all of 01-12, 1,100,090 attack and 56,863 benign. Test: all of 03-11, 600,909 and 56,965.
- Main: `src/train.py --day 01-12 --test-day 03-11`, 5 min 9 s.
- Ablation: the same with `--no-fingerprints` (without init_win_bytes_forward, init_win_bytes_backward,
  min_seg_size_forward), 4 min 40 s.

| Run | Model | Benign recall | FPR | Attack precision | Attack recall | F1 |
|---|---|---|---|---|---|---|
| both | Always attack | 0 | 1 | 0.9134 | 1 | 0.9547 |
| both | Packet-size rule (min_packet_length > 211.5) | 0.9972 | 0.0028 | 0.9997 | 0.8012 | 0.8895 |
| main | Logistic Regression | 0.9935 | 0.0065 | 0.9994 | 0.9994 | 0.9994 |
| main | Random Forest | 0.9848 | 0.0152 | 0.9986 | 0.9978 | 0.9982 |
| ablation | Logistic Regression | 0.9908 | 0.0092 | 0.9991 | 0.9989 | 0.9990 |
| ablation | Random Forest | 0.9894 | 0.0106 | 0.9990 | 0.9950 | 0.9970 |

Recall per attack (flows in the test set):

| Attack | Flows | Packet rule | LR | RF | LR ablation | RF ablation |
|---|---|---|---|---|---|---|
| ldap | 99,837 | 0.9996 | 0.9999 | 0.9999 | 0.9999 | 0.9999 |
| mssql | 99,942 | 0.9998 | 0.9999 | 0.9999 | 0.9999 | 0.9999 |
| netbios | 99,699 | 0.9036 | 0.9999 | 1.0000 | 0.9999 | 1.0000 |
| portmap (unseen type) | 99,599 | 0.9031 | 0.9989 | 0.9984 | 0.9990 | 0.9984 |
| syn | 100,104 | 0.0011 | 0.9990 | 0.9898 | 0.9956 | 0.9733 |
| udp | 99,855 | 1.0000 | 1.0000 | 1.0000 | 1.0000 | 1.0000 |
| udplag | 1,873 | 0.9124 | 0.9413 | 0.9215 | 0.9450 | 0.9226 |

What it shows, and what it does not:
- Recall holds on the new day; false alarms do not. Random Forest flags 1.5% of benign flows, up from 0.01%.
- Portmap is the only unseen attack type, and one packet-size threshold already catches 90% of it.
- 69% of the test attack flows repeat a training flow exactly, across days.
- UDPLag is different traffic on each day, so its recall compares unlike things.
- The ablation removes three columns, not every fingerprint: header-length columns remain.
- DNS, NTP, SNMP, SSDP, TFTP and WebDDoS are not on 03-11. This is a new day, not a new network.

Next: the chat reviews T9. T5 has not been started.

## 2026-12-23 (Claude Code, fifth session)
False-alarm checks: `src/explain_false_alarms.py` (no randomness, about 1 min). Of Random Forest's 866 false
alarms on 03-11, 785 are TCP and 86 are shared with Logistic Regression. Medians: 2 packets, 3 microseconds,
no reply, no payload, score 0.6065 (the review says 0.60; it rounds to 0.61). The six most common shapes
cover 349 alarms; none is benign on 01-12, and one occurs there as an attack (72 sampled flows).
Extra control: 93% of the false alarms have a shape never benign on 01-12, but so do 53% of the benign
flows it got right. New shapes alone do not explain the alarms.

T5 done, PRELIMINARY until the chat reviews it. Code committed first (a849835). Clean start with
`docker compose down`, then only README commands. The two were started by a shell script that waited for
READY, not typed into two terminals.
- `src/stream_score.py` with its new defaults: Logistic Regression trained on 01-12.
- `src/replay.py --rate 200 --rows 5000`: random flows from 03-11 (seed 42), replayed in time order.
- Sent 5,000 in 25.0 s. Scored 5,000. Wrong 4: 2 missed attacks, 2 false alarms.
- Latency: median 0.88 s, maximum 2.88 s (second batch, while Spark warmed up). READY came after 22 s.
- This is one demo run, not T10. The model was picked using 03-11, so this is not a clean test of it.
- Another project's Postgres container was running on the laptop at the time.

Two failures on the way: PySpark's vector_to_array needs pandas, which is not in the image, and my
replacement first needed a running Spark session at import. Both fixed without a new dependency.
7 unit tests pass.

Next: the chat reviews T5, then T6 slides.

## 2026-12-23 (Claude Code, sixth session)
T8 done, PRELIMINARY until the chat reviews it.

Address check: `src/check_addresses.py` (no randomness), report in docs/results/attack_addresses.json. The chat's
finding holds: all 1,700,999 sampled attack flows have 172.16.0.5 at one end, none of the 113,828 benign flows
does. New: in 1,857 attack flows it is the destination, and the source is then always the victim, 192.168.50.1 on
01-12 and 192.168.50.4 on 03-11. So the block list does not hold only that one address.

Live page: `src/dashboard.py` and `src/dashboard.html`, served by `src/stream_score.py` on port 8050. No new
dependency; the browser asked only localhost for data. Code committed first (6620e39), then a clean start with
`docker compose down` and the README commands, started by script and not typed in two terminals:
- `src/stream_score.py`, then `src/replay.py --rate 200 --rows 5000` (seed 42, 03-11 flows).
- Sent 5,000 in 25.0 s, scored 5,000, wrong 4 (2 missed, 2 false alarms), as in T5. Median latency 1.24 s, maximum 4.92 s.
- Page and terminal gave the same totals. Block list: 172.16.0.5 (4,539 flagged flows), 192.168.50.4, the
  victim (5), 192.168.50.8 and 192.168.50.9 (1 false alarm each).

Latency was higher than in T5 (0.88 s), and 1.94 s median, 8.30 s maximum in a first trial (with my own
monitoring loop also running, so not comparable), so the page was tested
off (`--port 0`) and on in turn, three runs each, `--idle 10`, run just before 6620e39 on the same code. All six: 5,000 scored, 4 wrong.

| Run | Page off, median / maximum | Page on, median / maximum |
|---|---|---|
| 1 | 1.19 / 4.77 s | 1.49 / 6.53 s |
| 2 | 0.84 / 2.78 s | 1.19 / 4.12 s |
| 3 | 1.26 / 6.36 s | 1.15 / 4.32 s |

The ranges overlap. The page may add a little delay; three runs each cannot settle it. Latency swings from run to
run without the page too, so T10 needs several runs per setting. The cause of the swing was not looked for.

After the recorded run the page got two display fixes (redraw on resize, status line after the scorer stops).
Scoring code did not change. 11 unit tests pass, each test file in its own container.

Next: the chat reviews T8, then T6 slides.

## 2026-12-24 (Claude Code, seventh session)
T7 done, PRELIMINARY until the chat reviews it. XGBoost 3.0.5 (`xgboost-cpu`) through `xgboost.spark`: library defaults
except seed 42, same splits, features and class weights as the other models. The newest XGBoost needs Python 3.12, so
3.0.5 was picked before any score was seen. The code was committed (7ba160b) before the real runs and train.py was not
changed afterwards. 4 GB driver, one run after the other:
- `src/train.py --day 01-12`, 6 min 0 s.
- `src/train.py --day 01-12 --test-day 03-11`, 6 min 6 s.

| Test | Model | Benign recall | FPR | Attack precision | Attack recall | F1 | False alarms | Missed attacks |
|---|---|---|---|---|---|---|---|---|
| same day | Logistic Regression | 0.9988 | 0.0012 | 0.9999 | 0.9976 | 0.9988 | 20 | 796 |
| same day | Random Forest | 0.9999 | 0.0001 | 1.0000 | 0.9996 | 0.9998 | 1 | 119 |
| same day | XGBoost | 0.9998 | 0.0002 | 1.0000 | 0.9998 | 0.9999 | 4 | 71 |
| unseen day | Logistic Regression | 0.9935 | 0.0065 | 0.9994 | 0.9994 | 0.9994 | 368 | 351 |
| unseen day | Random Forest | 0.9848 | 0.0152 | 0.9986 | 0.9978 | 0.9982 | 866 | 1,351 |
| unseen day | XGBoost | 0.9794 | 0.0206 | 0.9980 | 0.9999 | 0.9990 | 1,174 | 66 |

XGBoost recall per attack:
- Same day: dns 0.9989, syn 0.9992, ntp 0.9998, netbios 0.9999, webddos 1.0 (132 flows), the other seven 1.0.
- Unseen day: udplag 0.9952 (1,873 flows), syn 0.9998, portmap (unseen type) 0.9999, udp 1.0, ldap, mssql and
  netbios 0.9999.

What it shows: XGBoost misses the fewest attacks on both days, but on the new day it flags about 1 benign flow in 49,
the worst of the three. Why it does so has not been checked.

Repeatability: on the unseen day the older models' counts match T9 exactly. On the same day one count moved: Logistic
Regression has 20 false alarms, T4 had 21. No rounded score changed.
- `src/check_repeat.py` (seed 42, 31 min) trained Logistic Regression and XGBoost four times per split. All counts
  were the same each time, so XGBoost's 1,174 false alarms are not a one-off.
- That check missed the variation, because it is one Spark session. Running the T9 train.py as separate jobs gave 20, then
  21 with the old packages and 21 with the new ones. So the new packages are not the cause; it is noise of one flow.
- Likely cause, not proven: the same-day split shuffles the rows, so sums are added in a different order.

The image grew to 1.93 GB. On it, 12 unit tests, check_env.py and check_kafka.py pass. The live demo
(`src/stream_score.py --idle 10`, `src/replay.py --rate 200 --rows 5000`, seed 42) still scores 5,000 of 5,000 with the
same 4 wrong; median latency 0.84 s, maximum 2.50 s in this one run.

Next: the chat reviews T7. T12 has not been started and nothing was downloaded for it.

## 2026-12-24 (Claude Code, eighth session)
Starred check from the T7 review: `src/cutoffs.py` (no randomness), docs/results/cutoffs.json, committed first (c608748). All
missed-attack counts, shared false alarms and the same-day cut-off match. XGBoost's cut-off at FPR 0.0065 on 03-11 is 0.9539,
not 0.9533; the missed attacks are the same.

T12 done, PRELIMINARY until the chat reviews it. **The models trained on 01-12 fail on the new network.**
- `src/prepare_ids2018.py` (seed 42), 3 min 19 s. Raw counts equal the review's. Kept: docs/processed_counts_ids2018.csv.
- `src/compare_networks.py` (no randomness), before any score: 12 arithmetic rules hold for every sampled flow on all four
  days, so units and names agree as far as these can show. Benign medians are in docs/results/ids2018_columns.json.
- fwd_header_length_1 equals fwd_header_length in all 1,814,827 prepared 2019 rows, so it was dropped.
- Code, counts and medians were committed (aaedd99) before scoring. Nothing was changed after seeing the scores.
- `src/new_network.py` (seed 42, 4 GB driver), 7 min 6 s. Trained on all of 01-12 again, without that column.

Default 0.5 cut-off:

| Test day | Model | FPR | Benign recall | Attack precision | Attack recall | F1 | Recall per attack |
|---|---|---|---|---|---|---|---|
| 20-02 | Always attack | 1 | 0 | 0.1667 | 1 | 0.2857 | loichttp 1 |
| 20-02 | Packet-size rule | 0.0011 | 0.9989 | 0 | 0 | 0 | loichttp 0 |
| 20-02 | Logistic Regression | 0.3911 | 0.6089 | 0.0044 | 0.0087 | 0.0059 | loichttp 0.0087 |
| 20-02 | Random Forest | 0.1259 | 0.8741 | 0.4404 | 0.4954 | 0.4663 | loichttp 0.4954 |
| 20-02 | XGBoost | 0.1329 | 0.8671 | 0.4271 | 0.4954 | 0.4587 | loichttp 0.4954 |
| 21-02 | Always attack | 1 | 0 | 0.2199 | 1 | 0.3606 | hoic 1, loicudp 1 |
| 21-02 | Packet-size rule | 0.0009 | 0.9991 | 0 | 0 | 0 | hoic 0, loicudp 0 |
| 21-02 | Logistic Regression | 0.3094 | 0.6906 | 0.4109 | 0.7655 | 0.5348 | hoic 0.7615, loicudp 1.0 |
| 21-02 | Random Forest | 0.0036 | 0.9964 | 0.9832 | 0.7485 | 0.8499 | hoic 0.7615, loicudp 0 |
| 21-02 | XGBoost | 0.0003 | 0.9997 | 0 | 0 | 0 | hoic 0, loicudp 0 |

Diagnosis, cut-offs read off the test day itself:

| Test day | Model | AUC | Recall at FPR 0.001 | Recall at FPR 0.01 |
|---|---|---|---|---|
| 20-02 | Logistic Regression | 0.1735 | 0 | 0 |
| 20-02 | Random Forest | 0.7352 | 0 | 0.0000 (1 flow) |
| 20-02 | XGBoost | 0.7716 | 0 | 0.3597 |
| 21-02 | Logistic Regression | 0.6862 | 0 | 0 |
| 21-02 | Random Forest | 0.7791 | 0.0003 | 0.7655 |
| 21-02 | XGBoost | 0.9982 | 0.0170 | 1.0000 |

Control on 03-11 without the duplicate column (reviewed figures in brackets):

| Model | False alarms | Missed attacks | Missed at FPR 0.001 |
|---|---|---|---|
| Logistic Regression | 367 (368) | 353 (351) | 33,985 (1,868) |
| Random Forest | 685 (866) | 2,797 (1,351) | 42,506 (100,601) |
| XGBoost | 1,174 (1,174) | 66 (66) | 8,903 (8,903) |

How to read it:
- Random Forest looks best on 21-02 (FPR 0.0036), but its HOIC scores sit at 0.53, just over the cut-off, and its scores change
  when one redundant column goes. Do not present that as success.
- XGBoost on 21-02 ranks well and is cut in the wrong place: most HOIC flows score about 0.003. On 20-02 no cut-off helps.
- All three attack types are new to the models as well as the network, so the cause of the failure is not isolated.
- 21-02 is a partial day, LOIC-UDP has 1,730 flows, and precision depends on the sampling.
- The ranking at very low false positive rates is not stable, which weakens one line of the T7 review.

Next: the chat reviews T12. T13 has not been started.

## 2026-12-24 (Claude Code, ninth session)
Starred checks from the T12 review: `src/check_labels.py` (no randomness, prepared samples and saved T12 models), report in
docs/results/ids2018_labels.json. All figures match the review.
- 21-02 benign: 358,668 of 360,833 in the clock hour of HOIC, 358,523 of them sending exactly 935 bytes to a port from 1024 up,
  2,165 outside the hour. **The T12 false positive rates, AUC and cut-offs for 21-02 in the entry above are withdrawn.**
- Added: all 358,523 have both byte counts of a sampled HOIC flow with directions swapped; none outside the hour does.
- HOIC, 100,000 sampled: 76,147 empty (two packets, one way) and 23,853 with exactly 935 bytes back. Logistic Regression and Random
  Forest flag all of the first and none of the second. XGBoost flags none.
- 20-02: 47 of 500,000 benign flows link the victim and one of 10 attackers. Without them the false positive rates are 0.3911
  (Logistic Regression, unchanged), 0.1258 (Random Forest, was 0.1259) and 0.1329 (XGBoost, unchanged).

I had seen that 21-02's benign traffic was odd before scoring and only noted it. Checking it then would have caught this.

Next: T13 waits for the chat's note that 22-02 is ready. It has not been started.
