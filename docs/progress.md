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

## 2026-12-24 (Claude Code, tenth session)
T13 done, PRELIMINARY until the chat reviews it. **Adding 20-02 to training cuts false alarms, but the models then miss all of HOIC.**
- `src/prepare_ids2018.py --days 22-02` (seed 42): 9 flows with another date dropped, 500,000 of 1,048,204 benign kept.
- `src/compare_networks.py`: the 12 unit rules hold on 22-02 too.
- `src/check_reversed.py` (no randomness), before any score: 1 of 500,000 benign flows of 22-02 matches an attack flow with byte counts
  swapped (a web attack), 0 match HOIC or LOIC-UDP, 0 on 20-02. On 21-02, known to be bad, the same check finds 99.36%. Limit was 1%.
- Code and label check were committed (54efea4) before scoring.
- **First run failed:** `src/adapt_network.py` ran out of memory after 40 minutes with 12 of 15 models trained and part of the scores printed.
  I added `--reuse-models` (committed before the second run; method, data and seed unchanged) and ran
  `python src/adapt_network.py --reuse-models --driver-memory 3g`. Every score the first run had printed came out the same.
- Checks: "before" gives exactly T12's figures on 03-11. The 47 linked flows were taken out of 20-02's benign training rows.
- Test set N: benign flows of 22-02 (500,000) with HOIC (100,000) and LOIC-UDP (1,730) of 21-02.

Seed 42, default 0.5 cut-off, all 77 features:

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

Without the window and segment-size columns (74 features):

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

All measures, 77 features:

| Test set | Model | Trained on | FPR | Benign recall | Attack precision | Attack recall | F1 |
|---|---|---|---|---|---|---|---|
| N | Always attack | - | 1.0000 | 0.0000 | 0.1691 | 1.0000 | 0.2892 |
| N | Logistic Regression | before | 0.3558 | 0.6442 | 0.3045 | 0.7655 | 0.4357 |
| N | Logistic Regression | after | 0.1108 | 0.8892 | 0.0301 | 0.0169 | 0.0216 |
| N | Logistic Regression | control | 0.0116 | 0.9884 | 0.2291 | 0.0169 | 0.0315 |
| N | Random Forest | before | 0.2177 | 0.7823 | 0.4117 | 0.7485 | 0.5312 |
| N | Random Forest | after | 0.0043 | 0.9957 | 0.4482 | 0.0170 | 0.0328 |
| N | Random Forest | control | 0.0045 | 0.9955 | 0.8713 | 0.1485 | 0.2538 |
| N | XGBoost | before | 0.1576 | 0.8424 | 0.0000 | 0.0000 | 0.0000 |
| N | XGBoost | after | 0.0005 | 0.9995 | 0.8654 | 0.0170 | 0.0334 |
| N | XGBoost | control | 0.0000 | 1.0000 | 0.9931 | 0.0169 | 0.0332 |
| 03-11 | Always attack | - | 1.0000 | 0.0000 | 0.9134 | 1.0000 | 0.9547 |
| 03-11 | Logistic Regression | before | 0.0064 | 0.9936 | 0.9994 | 0.9994 | 0.9994 |
| 03-11 | Logistic Regression | after | 0.0044 | 0.9956 | 0.9996 | 0.9952 | 0.9974 |
| 03-11 | Logistic Regression | control | 0.0011 | 0.9989 | 0.8753 | 0.0007 | 0.0014 |
| 03-11 | Random Forest | before | 0.0120 | 0.9880 | 0.9989 | 0.9953 | 0.9971 |
| 03-11 | Random Forest | after | 0.0042 | 0.9958 | 0.9996 | 0.9210 | 0.9587 |
| 03-11 | Random Forest | control | 0.0008 | 0.9992 | 0.1724 | 0.0000 | 0.0000 |
| 03-11 | XGBoost | before | 0.0206 | 0.9794 | 0.9980 | 0.9999 | 0.9990 |
| 03-11 | XGBoost | after | 0.0237 | 0.9763 | 0.9978 | 0.9994 | 0.9986 |
| 03-11 | XGBoost | control | 0.0001 | 0.9999 | 0.0000 | 0.0000 | 0.0000 |

All measures, 74 features:

| Test set | Model | Trained on | FPR | Benign recall | Attack precision | Attack recall | F1 |
|---|---|---|---|---|---|---|---|
| N | Always attack | - | 1.0000 | 0.0000 | 0.1691 | 1.0000 | 0.2892 |
| N | Logistic Regression | before | 0.1623 | 0.8377 | 0.4896 | 0.7655 | 0.5973 |
| N | Logistic Regression | after | 0.1899 | 0.8101 | 0.4507 | 0.7658 | 0.5675 |
| N | Logistic Regression | control | 0.0842 | 0.9158 | 0.5943 | 0.6065 | 0.6003 |
| N | Random Forest | before | 0.2133 | 0.7867 | 0.4166 | 0.7485 | 0.5352 |
| N | Random Forest | after | 0.0855 | 0.9145 | 0.2229 | 0.1205 | 0.1564 |
| N | Random Forest | control | 0.0776 | 0.9224 | 0.2804 | 0.1485 | 0.1942 |
| N | XGBoost | before | 0.2562 | 0.7438 | 0.3779 | 0.7648 | 0.5058 |
| N | XGBoost | after | 0.0615 | 0.9385 | 0.4389 | 0.2363 | 0.3073 |
| N | XGBoost | control | 0.0187 | 0.9813 | 0.7142 | 0.2298 | 0.3477 |
| 03-11 | Always attack | - | 1.0000 | 0.0000 | 0.9134 | 1.0000 | 0.9547 |
| 03-11 | Logistic Regression | before | 0.0089 | 0.9911 | 0.9992 | 0.9989 | 0.9990 |
| 03-11 | Logistic Regression | after | 0.0091 | 0.9909 | 0.9991 | 0.9948 | 0.9970 |
| 03-11 | Logistic Regression | control | 0.0010 | 0.9990 | 0.1364 | 0.0000 | 0.0000 |
| 03-11 | Random Forest | before | 0.0187 | 0.9813 | 0.9982 | 0.9944 | 0.9963 |
| 03-11 | Random Forest | after | 0.0052 | 0.9948 | 0.9995 | 0.9063 | 0.9506 |
| 03-11 | Random Forest | control | 0.0002 | 0.9998 | 0.0000 | 0.0000 | 0.0000 |
| 03-11 | XGBoost | before | 0.0305 | 0.9695 | 0.9971 | 0.9989 | 0.9980 |
| 03-11 | XGBoost | after | 0.0273 | 0.9727 | 0.9974 | 0.9922 | 0.9948 |
| 03-11 | XGBoost | control | 0.0001 | 0.9999 | 0.9111 | 0.0001 | 0.0001 |

False alarms on N by kind of benign flow, 77 features:

| Model | Trained on | Empty, window 278/279 (30,764) | Empty, other window (74,200) | Not empty (395,036) |
|---|---|---|---|---|
| Logistic Regression | before | 17,616 | 30,598 | 129,670 |
| Logistic Regression | after | 17,616 | 32,401 | 5,381 |
| Logistic Regression | control | 639 | 3,831 | 1,324 |
| Random Forest | before | 30,764 | 71,647 | 6,414 |
| Random Forest | after | 1 | 2,123 | 6 |
| Random Forest | control | 65 | 2,132 | 35 |
| XGBoost | before | 30,764 | 31,055 | 16,971 |
| XGBoost | after | 0 | 264 | 5 |
| XGBoost | control | 0 | 8 | 4 |

The same with 74 features:

| Model | Trained on | Empty, window 278/279 (30,764) | Empty, other window (74,200) | Not empty (395,036) |
|---|---|---|---|---|
| Logistic Regression | before | 17,615 | 33,950 | 29,608 |
| Logistic Regression | after | 17,616 | 71,522 | 5,790 |
| Logistic Regression | control | 653 | 41,321 | 140 |
| Random Forest | before | 30,764 | 71,700 | 4,191 |
| Random Forest | after | 65 | 42,682 | 5 |
| Random Forest | control | 69 | 38,693 | 17 |
| XGBoost | before | 30,764 | 71,264 | 26,062 |
| XGBoost | after | 119 | 30,593 | 19 |
| XGBoost | control | 65 | 9,288 | 0 |

Diagnosis only, cut-offs read off the test set itself, 77 features:

| Test set | Model | Trained on | AUC | Recall at FPR 0.001 | at 0.01 |
|---|---|---|---|---|---|
| N | Logistic Regression | before | 0.5442 | 0.0000 | 0.0000 |
| N | Logistic Regression | after | 0.6992 | 0.0168 | 0.0168 |
| N | Logistic Regression | control | 0.7804 | 0.0169 | 0.0169 |
| N | Random Forest | before | 0.6950 | 0.0000 | 0.0000 |
| N | Random Forest | after | 0.8805 | 0.0166 | 0.0170 |
| N | Random Forest | control | 0.7776 | 0.0162 | 0.2497 |
| N | XGBoost | before | 0.6330 | 0.0000 | 0.0000 |
| N | XGBoost | after | 0.7228 | 0.0172 | 0.2415 |
| N | XGBoost | control | 0.9053 | 0.0170 | 0.3861 |
| 03-11 | Logistic Regression | before | 0.9996 | 0.9434 | 0.9995 |
| 03-11 | Logistic Regression | after | 0.9991 | 0.8328 | 0.9974 |
| 03-11 | Logistic Regression | control | 0.5044 | 0.0000 | 0.0136 |
| 03-11 | Random Forest | before | 0.9995 | 0.9293 | 0.9918 |
| 03-11 | Random Forest | after | 0.9990 | 0.8444 | 0.9784 |
| 03-11 | Random Forest | control | 0.7509 | 0.0000 | 0.0487 |
| 03-11 | XGBoost | before | 1.0000 | 0.9852 | 0.9997 |
| 03-11 | XGBoost | after | 0.9997 | 0.8943 | 0.9958 |
| 03-11 | XGBoost | control | 0.2590 | 0.0000 | 0.0006 |

The same with 74 features:

| Test set | Model | Trained on | AUC | Recall at FPR 0.001 | at 0.01 |
|---|---|---|---|---|---|
| N | Logistic Regression | before | 0.7705 | 0.0170 | 0.0170 |
| N | Logistic Regression | after | 0.7962 | 0.0168 | 0.0168 |
| N | Logistic Regression | control | 0.8450 | 0.0169 | 0.4455 |
| N | Random Forest | before | 0.6755 | 0.0000 | 0.0000 |
| N | Random Forest | after | 0.8447 | 0.0151 | 0.0170 |
| N | Random Forest | control | 0.7944 | 0.0168 | 0.1413 |
| N | XGBoost | before | 0.6876 | 0.0000 | 0.0000 |
| N | XGBoost | after | 0.8583 | 0.0170 | 0.0170 |
| N | XGBoost | control | 0.9021 | 0.0343 | 0.1523 |
| 03-11 | Logistic Regression | before | 0.9987 | 0.4464 | 0.9991 |
| 03-11 | Logistic Regression | after | 0.9984 | 0.8424 | 0.9950 |
| 03-11 | Logistic Regression | control | 0.5043 | 0.0000 | 0.0125 |
| 03-11 | Random Forest | before | 0.9992 | 0.8419 | 0.9904 |
| 03-11 | Random Forest | after | 0.9987 | 0.8946 | 0.9629 |
| 03-11 | Random Forest | control | 0.8392 | 0.0000 | 0.0001 |
| 03-11 | XGBoost | before | 0.9998 | 0.9860 | 0.9929 |
| 03-11 | XGBoost | after | 0.9984 | 0.8305 | 0.9642 |
| 03-11 | XGBoost | control | 0.6379 | 0.0017 | 0.0072 |

How to read it:
- 20-02 teaches the models what normal traffic there looks like, not what HOIC looks like. Its only attack is LOIC-HTTP.
- "Before" caught only empty HOIC flows, and flagged many empty benign flows with them. That was not real detection either.
- The gain partly rests on the window and segment-size columns, so it may not hold for another tool or network.
- N mixes two days, so its AUC may partly separate the days. The false positive rate and the recall each stand alone.
- One seed. Small differences between after and control should not be ranked.

Next: the chat reviews T13. T14 has not been started.

## 2026-12-24 (Claude Code, eleventh session)
T15 done, PRELIMINARY until the chat reviews it. **Counting flows per target catches the big HTTP flood on 20-02 and none of the
small UDP flood. The other two days could not be scored.**
Command: `python src/watch_crowd.py` (no seed: nothing is random). Code committed in 761c3be before scoring. Report: docs/results/watch_crowd.json.

| Day | Calm period | Attack windows caught | Attack flows in flagged windows | False alarms | Seconds to first alert |
|---|---|---|---|---|---|
| 20-02 | 6,351 s | 376 of 434 (0.8664) | 0.9974 | 37: 3.61 an hour, 5.07 a busy hour | 16 |
| 20-02, HTTP flood 10:13 to 11:16 | | 376 of 378 (0.9947) | 0.9987 | | 16 |
| 20-02, UDP flood 13:14 to 13:29 | | 0 of 56 | 0 of 797 | | never |
| 01-12 | 0 s | not scored | | | |
| 03-11 | 2.191 s | not scored | | | |

- Clock: 20-02 has a 12-hour clock. Read as written, afternoon traffic would have been the calm period, and with 14 minutes it would
  have passed the 10-minute rule. Fixed before scoring; evidence in dataset.md.
- The percentile limit is 683 flows per 10 s, against a victim mean of 0.3 and standard deviation of 0.59. So for the victim the percentile
  decided, not the z-score. The paper's equation 4 alone is still untested.
- False alarms: 169.254.169.254 (29) and 172.31.0.2 (8), out of 1,457,559 other address-windows. 16 more alerts lie inside the calm
  period itself and are not counted.
- Set in code before scoring, because the rules left them open: population standard deviation; whole windows only; the alert time is the
  end of the window; a busy minute has at least 10% of the calm median; attack windows over 10 minutes apart are separate episodes.
- Correction to T13: the 797 afternoon flows labelled LOIC-HTTP are all UDP, and the 100,000 sampled training attacks include some.
  So 20-02 did not hold LOIC-HTTP only, and the LOIC-UDP gain in T13 is not detection of a new attack.
- All 31 unit tests pass (9 files, 7 tests new). One of them runs the same counting function as a Spark stream and gets the same counts.

Next: the chat reviews T15. T14 has not been started.

## 2026-12-25 (Claude Code, twelfth session)
Comparison of the T15 rule's parts: `python src/compare_rules.py` (no seed). It repeats the chat's table exactly on 20-02: network
z-score 96 and 0 windows with 4 false alarms; per-address z-score 378 and 51 with 368,889; percentile 376 and 0 with 1,418; both 376
and 0 with 37. A diagnosis made after scoring. Report: docs/results/compare_rules.json.

T14 done, PRELIMINARY until the chat reviews it. **With a fixed checkpoint three kills lose no flow. Without one they lose 2,288 of 5,000.**
Command: `python src/crash_test.py` on Windows, seed 42, 30 flows a second. Code committed in aa45fee before the run.
Report: docs/results/crash_test.json.

| Run, 5,000 flows sent, 3 kills | Scored | Lost | Scored twice | Lost, repeats removed | Scored twice, repeats removed |
|---|---|---|---|---|---|
| Fixed checkpoint, killed at any moment | 5,000 | 0 | 0 | 0 | 0 |
| Fixed checkpoint, killed at the worst moment | 5,000 | 0 | 230 | 0 | 0 |
| No fixed checkpoint, the scorer as the demo starts it | 2,712 | 2,288 | 0 | 2,288 | 0 |

- Kills: `docker kill`, exit code 137 each time, after 1,010 / 2,511 / 4,010 flows sent (first run), 1,010 / 2,511 / 4,015 (no
  checkpoint) and 1,040 / 2,537 / 4,074 (worst moment). Kafka confirmed 5,000 messages in every topic.
- Flows lost without a checkpoint: places 973 to 1,756, 2,473 to 3,219 and 3,973 to 4,729 of the replay, one gap per kill.
- Seconds until ready again: 33 to 36, 27 to 28 and 31 to 33. With a checkpoint this includes the catch-up batch.
- Sending to score, median and maximum: 6.5 and 35.8 s, 0.9 and 4.3 s, 5.9 and 35.5 s. The fast second row is misleading: flows that
  would have waited are the lost ones.
- 4 wrong in every run (2 missed attacks, 2 false alarms), as in the demo of 23 December. No cut-off ledger line, no repeat with another prediction.
- Practice runs with 1,500 flows came first. Two at once slowed each other down and stretched a restart to 65 seconds, so
  the real runs went one after another, at 30 instead of 50 flows a second so that each restart fits between two kills.
- All 34 unit tests pass (10 files).

Next: the chat reviews T14. T16 has not been started.

## 2026-12-25 (Claude Code, thirteenth session)
Practice run checkpoint-e83ae5: it had no --hold (hold_seconds 0), and 167 flows were scored twice, none lost, no prediction changed. So
repeats happen without forcing. README says so in one sentence. Two caveats: another crash test ran beside it, which slowed Spark, and that early version of
the script killed the scorer right after a batch was saved, so the kill was aimed near the gap although the scorer did not wait in it.

T16 done, PRELIMINARY until the chat reviews it. **The live alert matches the offline run in every count and alert.**
Code committed in dc97cde before the runs. No seed: nothing is random. Speed 1 (real), watermark 5 s, trigger 1 s. Commands:
`python src/prepare_alert.py`, `python src/live_alert.py --report ...`, `python src/replay_crowd.py` (demo) or with `--start 10:10 --end 10:20` (test).
Reports: docs/results/live_alert_demo.json, live_alert_test.json, live_alert_test_repeat.json.

| Run at real speed | Flows | Spark's counts against the offline run | First alert after the first attack flow | Result after a window's end, median / largest |
|---|---|---|---|---|
| Demo, 10:12 to 10:16 | 72,081 | all 13,813 equal, same 12 alerts | 23.0 s | 7.0 / 11.1 s |
| Test, 10:10 to 10:20 | 197,479 | all 34,743 equal, same 37 alerts | 23.7 s | 6.9 / 19.8 s |
| The same test repeated | 197,479 | all 34,743 equal, same 37 alerts | 22.4 s | 6.4 / 6.8 s |

- First alert: 172.31.69.25, 1,445 flows against a limit of 683, window 10:14:00 to 10:14:10, in all runs and offline.
- Data time from first attack flow to window end: 16 s, as in T15. Wall-clock time to the alert: 22.4 to 23.7 s.
- Wait after a window ends: 5 s watermark plus 1.4 to 2 s (later data and the next batch). The last window of each replay closes sooner, because the
  end marker closes it.
- The 10:13:50 window holds the first 130 flows and is not flagged, live or offline: 36 of 37 attack windows caught in the test, 12 of 13 in the demo.
- Both replays start on a window boundary, so no window had to be left out. The code leaves out an incomplete first one.
- Slowdown in the first test: from the 10:17:20 window to the end results came 6.9 to 19.8 s after their window ended (normal is 6.4 to 7), a batch took up to 9.8 s, and the replay
  fell 7.6 s behind. The sender is a separate container, so the whole laptop slowed. The Windows log shows background activity in those minutes. That is a hint,
  not proof. I repeated the test once to check: largest wait 6.8 s, largest batch 1.2 s. Both are reported.
  The demo run also had waits of 8 to 11.1 s. Waits are measured on the replay's schedule, so they include any time the sender was behind.
- Before the repeat only the page and the report changed: the missed UDP flood moved up under the alert, and each window's wait is now listed.
- After the recorded runs the page changed once more: it had shown all 37 alerts under the victim's address, although one is the false alarm on
  169.254.169.254. It now names other flagged addresses apart. Checked with a replay of 10:16 to 10:18 at 3 times real speed; the reports are unaffected.
- Smoke tests used 09:00 to 09:03, which has no attack, at 3 and 6 times real speed. They are not results.
- All 38 unit tests pass (11 files, 4 new).

Next: the chat reviews T16. T6 has not been started.

## 2026-12-25 (Claude Code, fourteenth session)
T16 is accepted. Page fix from the review, no change to the rule, the counts or the reports:
- When the target shown is above the network limit without an alert, a sentence under the chart title says why, with its own limit.
- That own limit is a second, dotted line. The scale grows to include it, unless it is more than twice the rest of the chart.
- Both limit labels stand right of the plot and cannot cover the line.
- Which sentence to show is decided in live_alert.py, with a new unit test. All 39 unit tests pass (11 files).
- Checked in the browser at 1366 x 768: `python src/replay_crowd.py --start 10:12 --end 10:14:30`, real speed, no report written. Same alert
  window and count as before (10:14:00, 1,445 flows), up 24.3 s after the first attack flow. After this check one wording was shortened.

Next: the chat reviews the page and drafts T6. Nothing else has been started.

## 2026-12-25 (Claude Code, fifteenth session)
T17 done, PRELIMINARY until the chat reviews it. **Four of the paper's six models work on our data; Naive Bayes and K-Means do not.**
Code committed in 9cc820a before the run. Seed 42, nothing tuned. Commands: `python src/paper_models.py`, `python src/paper_figures.py`,
`python src/explain_port.py` (in the container), `python src/system_config.py` (on Windows).
Reports: docs/results/paper_models.json and paper_models_port.json. All tables: docs/paper-comparison.md.

| Unseen day, 20 features with the port | Accuracy | Balanced accuracy | False alarms (of 56,965) | Missed attacks (of 600,909) |
|---|---|---|---|---|
| Always attack | 91.34 | 50.00 | 56,965 | 0 |
| XGBoost | 99.55 | 97.66 | 2,627 | 351 |
| Random Forest | 99.52 | 98.15 | 2,003 | 1,159 |
| SVM (linear) | 99.64 | 99.41 | 496 | 1,889 |
| K-Means | 25.33 | 59.10 | 33 | 491,189 |
| Naive Bayes | 92.22 | 64.06 | 39,875 | 11,308 |
| Logistic Regression | 99.80 | 99.49 | 500 | 796 |

- "Always attack" has the same counts as in T4 and T9, so the test rows are the same.
- The scores come from the saved models, loaded again and run on the raw test rows. T20 can stream exactly these.
- With the port XGBoost raises more false alarms on both days, but misses fewer attacks. Random Forest raises more on the same day and fewer on the unseen day. explain_port.py was added after the scores were seen, as a diagnosis; it trains nothing.
  Its first runs came before its commit. It was then extended with a fairer control, committed (4ea03ac) and run again; the report is from that run.
- One setting in paper_models.json was a bare NaN, which is not valid JSON. It is now the text "NaN"; no result was touched.
- SVM and Logistic Regression used all 100 allowed steps in every run.
- matplotlib 3.9.4 was added to the image, for the figures. The image was rebuilt before the run.
- 7 new unit tests; all 46 pass (12 files). They and a trial on made-up rows ran before the real run.
- First version of system_config.py failed on Windows, because Docker's launcher there breaks multi-line arguments. The code now goes in through standard input.

Next: the chat reviews T17. T20 has not been started.

## 2026-12-25 (Claude Code, sixteenth session)
T20 done, PRELIMINARY until the chat reviews it. **The paper's gain from Kafka and Spark does not repeat: accuracy stays the same, and on this laptop Spark trains
slower for five of the six models.**
Code committed in 7e7f508 before the runs, the K-Means diagnosis in 840582d after the training scores were seen and before it ran. Seed 42, nothing tuned.
Commands: `python src/prepare_comparison.py`, `python src/training_times.py` (Kafka stopped), `python src/explain_k_means.py` in the container;
`python src/stream_vs_batch.py`, `python src/comparison_tables.py` on Windows. All tables: docs/with-without.md.

- Stream: 6 times 20,000 flows at 200 a second. Sent 20,000, lost 0, repeated 0 each time. 0 of 120,000 predictions differ from the batch.
- Delay: medians 0.68 to 0.78 s; largest 1.63 to 1.88 s, XGBoost 3.45 s in its first batches.
- Training on all 1,156,953 rows, Spark / without, median seconds: XGBoost 11.74 / 3.68, Random Forest 45.66 / 16.37, SVM 16.62 / 38.91,
  K-Means 5.59 / 0.59, Naive Bayes 0.77 / 0.50, Logistic Regression 8.96 / 6.34. No fit came near the 30-minute limit.
- **K-Means depends on its random start, and this also touches T17.** Unseen day, ten seeds: Spark reaches 25.33 three times, 90.72 six times and 91.34 once;
  scikit-learn 25.33 and 90.72 five times each. T17's 25.33 is one of these. 90.72 is the better clustering by K-Means' own measure, and still below "always attack" (91.34).
- **Training again in Spark moves the counts, although seed, settings and rows are the same as in T17.** False alarms / missed attacks on 03-11, T17 then T20:
  SVM 496 / 1,889 then 498 / 1,256; Random Forest 2,003 / 1,159 then 2,045 / 871; XGBoost 2,627 / 351 then 2,559 / 381; Logistic Regression 500 / 796 then
  499 to 501 / 780 to 789. Likely cause, not tested: the rows are stored in another order. The SVM also stops at 100 steps without having settled, which probably makes it
  sensitive to that. The stream test uses the saved T17 models.
- Spark's three Logistic Regression runs on all rows differ slightly (499 to 501 false alarms), as seen in T7. All other repeats gave identical counts.
- XGBoost without Spark took 10.05 s once on 10% of the rows, against 0.34 and 1.00 s. It was the first fit after a Spark session ended. Not explained, and reported.
- Two rules could not work as written; both were noted in handoff.md before the run.
- 6 new unit tests; all 52 pass (13 files). After the run only the table script changed (the K-Means table) and its test was run again.

Next: the chat reviews T20. T21 has not been started.

## 2026-12-26 (Claude Code, seventeenth session)
T21 done, PRELIMINARY until the chat reviews it. **"Unknown attack" does not work: Portmap, the only new type on 03-11, is called unknown in 0.24% of its flagged flows, while the known types
SYN (35%), UDP (22%) and UDP-lag (67%) are called unknown far more often.** The cut-off stays as it was set.
- Order: code d7217cb (pushed before any run), cut-off aebb4c5 (from 01-12, before any 03-11 flow was scored), then the 03-11 batch, then the live replay alone.
- `python src/train_types.py` (seed 42): 770,060 training and 330,030 test flows; 68.7% named correctly; cut-off 0.48075. SSDP 6.6% and UDP-lag 1.2% correct even on the same day.
- `python src/risk_levels.py`: 657,874 flows. False alarms 2,003 and missed attacks 1,159, the same as in T17; no flow at exactly 0.5. Classes, attack: 1,159 normal, 534,085 known, 65,665 unknown.
  Benign: 54,962, 1,949, 54. On recorded times 99.8% of attack flows and 2.1% of benign flows (10.5% of the unprotected) would have been stopped, with immediate decisions.
- `python src/response_test.py` (20,000 flows, 200 a second): none lost, live equals offline for class, risk, action and every response. First block after 4 flows and 0.165 s by the rule, after 514 flows and 3.151 s
  with the real delay. Attack flows stopped 99.84% and 95.11%; benign 44 and 33 of 1,769 (399 of them unprotected).
- Recounted from the log with separate throw-away code: same blocks (0.165 s and 60.165 s), same 17,339 stopped attack flows, all 20,000 predictions equal T20's.
- The live page was looked at in a separate replay at 1366 x 768: class, risk and action are shown, no errors, no sideways scrolling. Afterwards only one sentence was added to it.
- Median delay 1.53 s against 0.7 to 0.8 s in T20. Likely cause: a second forest. Not tested.
- 12 new unit tests; all 64 pass (14 files).
- Docker Desktop was not running at the start and was started.

Next: the chat reviews T21. T22 has not been started.

## 2026-12-26 (Claude Code, eighteenth session)
T22 run, PRELIMINARY, **not passed by the letter of the rule**: five of six models are identical from HDFS and from local files, but one of two Logistic Regression runs from HDFS
(500 false alarms, 796 missed) lies outside the two local runs (503, 788 both times). The chat decides.
Code and open details committed in ac80bdd and pushed before any run on real data. Seed 42. Commands: the steps `store`, `read`, `train`, `one-thread` and `reload` of `src/hdfs_storage.py`.
- Store: 268 files (266 Parquet), 127,644,191 bytes, read back from HDFS with equal SHA-256. One copy of each block. Copying took 64 s, most of it probably reading the slow Windows folder.
- Row order: same files, rows and order in all 8 partitions, for both days (1,156,953 and 657,874 rows).
- Train (local, HDFS, HDFS, local; 14.7 minutes): XGBoost, Random Forest, SVM, K-Means and Naive Bayes give the same answer for every test flow in all four runs, and T17's counts. Medians and scaling are
  equal to the last digit. Logistic Regression: 13 flows differ in the first HDFS run, 0 in the second. 500 / 796 is also T17's result, from local files.
- One thread, Logistic Regression only: 500 / 796 from both sides, 0 flows differ.
- Reload, after a restart of HDFS, in a new process: the six T17 models from HDFS give T20's answers for all 20,000 flows, 0 differences. The newly trained ones differ from the local ones in 1 flow, Logistic Regression.
- Read, median of 3 rounds: container disk 0.76 s, HDFS 1.37 s, project folder 6.33 s. Files in the memory of the operating system.
- `hdfs fsck /` afterwards: healthy, 424 blocks, average 1.0 copies, none missing or short of copies. Heap limits 256 MB each. During training both nodes together took about 0.6 GiB, Spark 4.3 GiB (one look, by hand).
- Kafka was stopped. HDFS was stopped afterwards; its data stays in two Docker volumes.
- paper_models.run() got an optional list of models to train; without it nothing changes. docs/system-config.md was written again, with Hadoop.
- 4 new unit tests; all 68 pass (15 files), before the run and again after it.

Next: the chat decides on T22. T10 has not been started.

## 2026-12-27 (Claude Code, nineteenth session)
T10 done, PRELIMINARY until the chat reviews it. **4,000 flows a second is the highest rate that passes. 8,000 fails because of one run of three (95th percentile 5.56 s), which was probably disturbed. More threads
help little: 1.25 times as fast with 4, 1.13 with 8.**
Code and open details fd104bd, pushed before any run on 03-11. `python src/speed_test.py` (39 planned runs), then `python src/speed_test.py --steps extra` (12 runs, rules in 6d6ab97, before they ran). Seed 42.
- Interruption: after 10 runs the script stopped, because the sender needed more than 180 s to load its messages. Nothing had been sent. Messages packed (same SHA-256), fix 1355090, run repeated, the 10 runs kept.
- All 51 runs valid: 36,306,000 flows sent, stored and scored once; 0 predictions differ from the batch (2,003 false alarms and 1,159 missed in one pass, as in T17).
- 8,000, round 2: batches took up to 4.9 s from second 54 to 85 (14:32:11 to 14:32:42). Shorter slow spells of 1.5 to 1.9 s around seconds 23, 39 and 114; most other batches 0.6 to 1.0 s. Windows logged an app change at 14:32:09, a Chrome process started at 14:32:21. Repeated: 1.47, 1.48, 1.48 s.
- 16,000, extra: demo setup 4.87 (pass), 11.28 and 9.03 s (fail, queue grows by 1.9 and 1.4 s of traffic); 4 threads 1.80, 1.72, 1.73 s; 8 threads 1.99, 2.22, 1.90 s.
- Threads at 8,000 (1, 4, 8; 3 runs each): all nine pass, 95th percentile 1.33 to 1.55 s.
- Little's law: counted / calculated 0.93 to 1.06 in the 39 runs that passed.
- Processor, at 4,000 a second: scorer 0.6 cores, sender 0.1, Kafka 0.5. Kafka uses 0.45 even at 100 a second; probably mostly its health check, which starts a Java program every 5 s. Not tested.
- No other container ran before or after any run; laptop plugged in. The slow start of Spark (up to 3.4 s for a batch) lies in the 30 s left out.
- stream_score.py has new options; without them the demo works as before: checked afterwards with 2,000 flows each, the plain demo with its page and the one with --response. 11 new unit tests; all 79 pass (16 files) before the runs and again after them.

Open: the README sentence on six local Logistic Regression runs (chat, T22 answer) needs a committed script first. Not done, because this session was for T10 only.
Next: the chat reviews T10. T19 has not been started.

## 2026-12-28 (Claude Code, twentieth session)
T19 built and tested, PRELIMINARY until the chat reviews it. **`python demo.py` starts the complete live system; three starts in a row worked without help.** No tag set.
Code 3eb666e, pushed before the test. `python src/demo_test.py`, sample seed 42.
- Command to ready page: 197.0 s with Docker closed before (28 s Docker, 24 s Kafka, 145 s scorer), 89.3 s with Docker open, 76.6 s after the crash. Two more starts: 81 s (trial, on battery), 64 s (Kafka running before).
- Why the first start was slow is not known. The demo reported 1.1 GB of free Windows memory, but a later start with the same 1.1 GB was ready after 73 s (data/logs/t19_beside.log, uncommitted helper script).
  The difference is that Docker had only just opened. Plausible: everything had to be read from disk again. Not tested.
- Windows went to standby for about a second at 11:04:32 (power button), during the start that took 89 s.
- Crash: demo.py killed 40 s into the replay. Scorer, replay and Kafka stayed behind, running. The next start removed the first two, used Kafka on, and stopped it at the end.
- Counts, both full runs: 20,000 sent and scored once, 18,265 flagged, 34 missed, 68 false alarms; class, risk and response equal offline for every flow; stopped 18,202 attack and 44 benign flows, all as in T21.
  Part 2: 72,081 flows, 13,813 counts and 12 alerts equal offline, all as in T16.
- Browser at 1366 x 768, both parts, start to end, during the first full run: the whole risk section is visible without scrolling, down to pixel 576, so also in a window 650 high. No errors in the console.
- Peak memory in Docker 4.2 GB. The limit in the check was 4.0 during the test and is 4.5 now; nothing else in demo.py changed after the test.
- Branches the test does not reach, tried afterwards: part 2 when it does not fit beside part 1 (1,000 flows, limit forced; ready 22 s after Enter), `--part 2` alone (ready after 26 s, page opened in
  Chrome, the default browser), a missing file and a used port (one plain sentence each), a second start beside a running demo (refused). `--part 1` alone was started, and killed once while it was starting; the next start cleaned up and got ready.
- Enter came through a pipe in all runs above. So once more in a console window of its own, with real key events: Enter started the replay (2,163 flows scored 12 s later), Ctrl+C ended it in 3.5 s, nothing was left.
- First trials: one failed on a wrong label option and cleaned up after itself; in one the laptop lid was closed for 7 minutes, so it gave up after its time limit and cleaned up. The demo now keeps Windows awake, but a closed lid still wins.
- Six runs of Logistic Regression without Hadoop: `python src/check_repeat.py --paper --repeats 6`, seed 42, 8 threads: 500 / 796 three times, 503 / 788 three times. Sentence added to README (open since T22).
- 7 new unit tests; all 86 pass (17 files).

Next: the chat reviews T19. Then the tag `paper-complete` and phase 2.

## 2026-12-28 (Claude Code, twenty-first session)
T23 started. Code for the search committed before any run: `src/detector.py`, `src/search_detector.py`, 12 unit tests. What the rules leave open is decided at the top of both files.
Timed 6 of 120 jobs with `--time`, which prints no scores: everything takes minutes, far below the limit of 3 hours, so no setting was cut. Logistic Regression without penalty on all columns had not
settled after 3,000 steps; the limit is now 20,000. Changed before any score was looked at.
Search done on 01-12 alone, 224 candidates, 760 s: `python src/search_detector.py`, sample seed 42, model seeds 42 and 43. Every Logistic Regression settled. Full table: docs/results/detector_search.csv.
**Winner: XGBoost, 60 usable columns without ports (F4), depth 6, 100 trees, weight 1 per leaf, cut-off set for 0.5% false alarms; score 0.99866, worst type dns 0.9974.** Committed before 03-11 was opened for T23.
Honest view: apart from the cut-off and the left-out copies and constants, this is the XGBoost of T9, not a new kind of model. The best Logistic Regression scores 0.958 only because of WebDDoS (0.555);
without WebDDoS the combination "only if both say so" would have won.
**Result, PRELIMINARY: a trade, not an improvement** (chosen on 01-12, but the ideas were formed by people who had seen 03-11). `python src/final_detector.py` export, test, paper, equal, speed, diagnose, summary; seeds 42 to 46; code 0c71106, the diagnosis step was added after the winner's scores were seen.
- 03-11, medians: winner 6,862 false alarms and 25 missed, Logistic Regression 502 and 793. Neither range overlaps. Balanced accuracy 0.9398 against 0.9949.
- Cause: the cut-off set on 01-12 (probability 0.006 for seed 42) does not hold for the benign flows of 03-11. T14 had seen the same: 0.0014 on the one day, 0.9539 on the other. The rule for the cut-off repeated a known weakness.
- Same day 57 and 1 (not independent of the search). 20-02: 50,323 missed, 125,134 to 155,906 false alarms.
- Spark pipeline and search version: 0 of 20,000 flows of 01-12 and 0 of 657,874 of 03-11 differ, scores identical.
- Logistic Regression with shuffled rows gives a third result besides the two known ones: about 497 and 694.
- Correction to the search entry above: "would have won" holds only among the 224 candidates as built. Without WebDDoS the search would have picked another Logistic Regression (F5, penalty 0, log False) and so another combination.
- The paper's Logistic Regression setup is number 184 in the search and number 173 without WebDDoS in the score, so WebDDoS is not why it ranks low.
- 15 new unit tests; all 101 pass (18 files).

Next: the chat reviews T23. T24 not started.

## 2026-12-28 (Claude Code, twenty-second session)
T23 was accepted as a trade. **T26 done, PRELIMINARY: setting the cut-off from local normal traffic fails on 20-02 and is a trade on 03-11** (the idea comes from a diagnosis that read 03-11, so 03-11 is a repair on a known case).
`python src/local_cutoff.py` winner, paper, evaluate; model seeds 42 to 46, mixed-in flows seed 42; code 6d3bf42, committed before the run. Afterwards only the drawing of the figure was changed. What the rules left open is decided at the top of the script.
- Before evaluating: the winner's five models were built again (T23 had saved only seed 42) and the paper's 25 loaded. All 35 counts of T23 reproduced exactly, cut-offs too.
- 20-02: with the new cut-off all six models miss 99,999 or 100,000 of 100,000 attack flows. The normal traffic there contains flows with higher scores than the attack.
- 03-11, medians, same test flows: winner 6,484 / 19 with the old cut-off, 585 / 88 with the new one; Logistic Regression 467 / 661 and 353 / 1,476. Trade in both comparisons.
- 03-11 loses all of Portmap and 81,505 NetBIOS flows, because they fall into the 50 minutes of calibration.
- Logistic Regression, SVM and Naive Bayes missed 99.9% or more on 20-02 with the old cut-off already; only the tree models lost detection.
- Equal scores make the new cut-off stricter than the 0.5% asked for, most of all for Random Forest on 03-11 (0.00 to 0.19%).
- 1% attack flows in the calibration set are enough to ruin the cut-off.
- 12 new unit tests; all 113 pass (19 files).

Next: the chat reviews T26. T24 not started.

## 2026-12-29 (Claude Code, twenty-third session)
T26 was accepted. **T18 done, PRELIMINARY: counting packets catches the UDP flood that flow counting missed, but with over 1,100 false alarms instead of 37. It stays offline** (a repair on a known case; no other day to test it on).
`python src/watch_packets.py`, no seed (nothing random), and `python src/local_cutoff.py ranking`, model seeds 42 to 46; both 2026-12-29, code ec758a3, committed and pushed before the run and not changed since.
Seen in the raw 20-02 file before the commit: every duration and packet count is readable, none is negative, the longest flow lasts 120 seconds. No packet count per address or per window was looked at.
- Flows alone, dated by the start: identical to T15 (limit 683, 376 of 378, 0 of 56, 16 s, 37 false alarms, 3.61 an hour).
- Packets, by start: 377 of 378 and 56 of 56 windows, 1,121 false alarms on 115 addresses. By end: 377 of 378 and 49 of 49, 1,135 on 118 addresses.
- "Either one" equals packets alone: the packet rule also flags all 37 false alarms of the flow rule.
- The packet rule already flags 280 windows inside its own calm period (by end), the flow rule 16. So it was too loose from the start.
- The UDP flood has about 62 times the packets of the HTTP flood; "small" was wrong and is corrected in README, not yet on the live page.
- First UDP alert after 3 s by start, 123 s by end. Only the second is possible in real use.
- Condition for the live page (half of the UDP windows, at most 74 false alarms): not met, for either way.
- Ranking table for T26: all 12 medians equal the chat's. The rest of the T26 report is unchanged.
- 9 new unit tests; all 122 pass (20 files).

Next: the chat reviews T18. T25 not started.

## 2026-12-29 (Claude Code, twenty-fourth session)
T18 was accepted. Its three follow-ups are done (`python src/local_cutoff.py udp`, model seeds 42 to 46; `python src/watch_packets.py --own-addresses`, no seed; both 2026-12-29):
- The flow models on the UDP flood alone, 139 of its 797 flows in the sample, median of 5 seeds: winner 139, XGBoost 36 (0 to 36), Naive Bayes 4, the other three 0. The winner flags more than a quarter of the benign flows there.
- 145 false alarms of the packet rule are on the network's own addresses, for A and B, as the chat counted.
- The live page no longer calls the missed UDP flood small.

**T25 done, PRELIMINARY: by the rule V3 is faster, 1.41 times V0 at 4 threads. Writing from the tasks alone (V1) is no clear gain, and with one thread it is slower.**
`python src/fast_test.py`, seed 42, 2026-12-29, 13:24 to 14:21. Code and open decisions committed and pushed before the first run on 03-11; before that a dry run on 01-12 flows.
Only `--side-lines` was added after the run: it takes medians of what the report already holds and changes no measurement.
- 4 threads, middle of 3: V0 18,497, V1 19,514 (1.06), V2 22,056 (1.19), V3 26,052 (1.41). 1 thread: 14,987, 11,186, 16,304, 11,772.
- 31 runs, 15,144,000 flows sent: none lost, no prediction different from the batch, no repeats outside the crash test.
- Time outside Spark's tasks per 20,000 flows, 4 threads: 0.61, 0.28, 0.45, 0.13 s. The tasks themselves take longer when they write: 0.74 s instead of 0.47 s (V1 against V0).
- Side lines, not deciding: without the Python work after collecting V0 would reach 22,064 and V2 27,172, about as fast as V3. With equal batches of 50,000 V3 is 1.18 times V2, so about half of the gain is the bigger batch. From flow 100,000 on V3 is 1.30 times V0.
- Delay at 200 a second: V3 0.67 s, V0 0.72 s, so no trade. Crash of V3: 0 lost, 41,634 repeats, 24 s without results.
- V0 is close to T10 (14,489 and 18,083).
- The script's first dry run stopped because another project's container was running. It was no longer running before the real runs. During the run on 03-11 the laptop was not completely idle: at 13:44 the state was looked up once, during V3 with 1 thread, round 2.
- 18 new unit tests; all 140 pass (21 files).

Next: the chat reviews T25. T24 not started, the owner decides.

## 2026-12-29 (Claude Code, twenty-fifth session)
T25 was accepted. **T27 done, PRELIMINARY: context helps both models on 20-02 by the rule, but neither comes near counting without a model** (a repair on a known case).
Code, tests and open decisions committed and pushed (9bbab62) before the first run on 03-11 or 20-02, and not changed since. Tried on 01-12 only (`python src/context_features.py windows --day 01-12`, `join --day 01-12`, `try`, seed 42).
- 50,063,112 raw flows counted, as many as in T3; none without a readable time, duration or packet count.
- On the same-day split flow only gives exactly T23's counts (Logistic Regression 162 false alarms and 2,082 missed, XGBoost 625 and 273). With context the numbers there are close to perfect, as the rules expect: no result.
- Run on 2026-12-29, 15:49 to 16:20, seeds 42 to 46: `python src/context_features.py windows` and `join` for 03-11 and 20-02, then `rules`, `train`, `score`, `evaluate`. Every step passed at the first attempt.
- Balanced accuracy on 20-02, median (flow only, context only, both): Logistic Regression 0.435, 0.674, 0.520; XGBoost 0.644, 0.806, 0.661. Counting flows 0.995, counting packets 0.993.
- Answers: context helps yes / yes (5 of 5 seeds each), better than counting no / no (0 of 5), no harm yes / yes (+0.004, +0.017 on 03-11).
- A weak yes: Logistic Regression with both still misses 95,544 of 100,000 attacks; XGBoost misses more than before (60,263 instead of 53,865) with fewer false alarms (29,730 instead of 67,328).
- Context only beats both on 20-02 for both models. With the local cut-off nothing gets above 0.54.
- Typical flows to the target of an attack flow in 10 seconds: 72,163 on 01-12 (all prepared flows, printed by `try`, not in the report), 1,669 in the HTTP flood of 20-02, 20 in the UDP flood.
- Checks passed: raw flows as in T3 and T15, no unreadable value on any day, every prepared flow has its window, flow only equals T26 (counts at both cut-offs, ranking), every window, limit and false alarm of the counting rules equals T18 way B.
- 10 new unit tests; all 150 pass (22 files).

Next: the chat reviews T27. By its rules no further experiments: the paper and the slides follow.
