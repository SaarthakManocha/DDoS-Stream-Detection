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
