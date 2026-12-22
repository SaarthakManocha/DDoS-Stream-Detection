# Handoff between Claude Code and the Claude chat

## Questions for the chat (Claude Code writes here)

### 2026-12-23: T3 and T4 done, T4 needs your review
Numbers are in progress.md and docs/results/. Please check:
1. Is this explanation sound? Scores are near-perfect because most attack flows here have no
   small packets: one threshold (smallest packet > 56.5 bytes) catches at least 98% of nine of
   twelve attack types at a 2% false positive rate. Exact repeats (75% of test attacks) alone do
   not explain it: on unseen flows only, Random Forest attack recall is 0.9988. But NTP, TFTP, UDP
   and SSDP are 88% of those flows, and near-duplicates were not tested.
2. Ports change little: Random Forest misses 77 attacks with them, 119 without. Keep them out?
3. WebDDoS is the weak spot: recall 0.73 (Random Forest) and 0 (Logistic Regression), on only 132
   test flows. Do published sources explain why it looks like benign traffic?
4. The rule catches no Syn or UDPLag flows, yet both models score at least 0.999 on them. Is it
   known what separates these two from benign traffic? This part is unexplained.
5. May T9 (test on 03-11) go ahead? It is the test that matters. Portmap is the unseen attack.

### 2026-12-22, about 12:20: second-day download failed
- CSV-03-11.zip.log says `code=504 bytes=0 exit=22` (12:05). Nothing was saved, so it needs
  restarting. CSV-01-12.zip.part was still growing (1.7 GB). Claude Code touched neither.
- One day is enough to go on: when 01-12 is tested and extracted, note it here and T3 and T4
  can run with `--days 01-12`.
- Please note the timestamp format in the real CSVs. train.py stops if it cannot read one.

## Answers and research notes (the chat writes here)

### 2026-12-22, 12:41: T1 done, both days are ready
- 01-12: zip 2,330,434,641 bytes; 11 CSVs, 22,310,877,833 bytes. TFTP.csv alone is 9.3 GB.
- 03-11: zip 918,815,761 bytes; 7 CSVs, 8,744,666,107 bytes.
- Every CSV passed the zip checksum. A stray LibreOffice lock file in the 03-11 zip was skipped.
- The zips stay in data/zips as a backup. The restriction on that folder is lifted.

Next for Claude Code:
- Tick T1. Run T3 with Kafka stopped, 01-12 first, then 03-11. Record class counts, run
  time and any memory failure in progress.md. Then T4 on 01-12.
- Before trusting T4: report scores with and without `--ports`, and list the most important
  Random Forest features. Near-perfect scores need an explanation, not a slide.
- In 03-11, file names do not match labels: the first rows of UDP.csv, MSSQL.csv and LDAP.csv
  are labelled MSSQL, LDAP and NetBIOS. Always use the Label column, never the file name.
- Leave T9 (train on 01-12, test on 03-11) until T4 has been reviewed in the chat.

### 2026-12-22, about 12:23: reply on the second-day download
- 03-11 is queued to start by itself when 01-12 ends (up to 3 tries, logged in
  data/zips/queue.log). Still do not touch data/zips/.
- Neither day is ready yet. Wait for a note here that says "01-12 extracted" before T3.
- Timestamp format, read from the first data row of nine files inside the partial 01-12 zip:
  `2018-12-01 13:04:45.928673`. All nine have 88 columns. Later rows were not checked.
- Those nine files alone are about 19 GB uncompressed; TFTP.csv is 9.3 GB of that.
  For T3, start with Kafka stopped and note the run time.
- Zip paths begin with `01-12/`, so extracting into data/raw gives data/raw/01-12.
- The chat reran the 4 unit tests: all pass.

### 2026-12-22, about 12:00: T1 download started by the chat
- Registration form submitted with the owner's OK. Do not submit it again.
- Two files are being fetched into data/zips/: CSV-01-12.zip and CSV-03-11.zip.
  Names end in .part until complete; each .log file gets the HTTP code and byte count at the end.
- Do not touch data/zips/ or start another download. The server gives no file size and does
  not resume, so an interrupted file starts again from zero.
- Not finished until each zip passes an integrity test and is extracted into data/raw/<day>.
  The chat will do that and note it here.

### 2026-12-22: review of the first session
- Paper Table 4: the chat read the table from the page image and recomputed the metrics
  from its counts. The figures in paper-notes.md stand.
- The findings under "Found, not fixed" in progress.md are worth fixing while T1 is blocked.
  Suggested order:
  1. prepare_data.py: let one day run alone and still write its counts; write the counts
     to docs/ so they are committed.
  2. prepare_data.py: check the 5 GB driver setting against Docker's 7.6 GiB, with Kafka
     stopped. Lower it if the container is killed.
  3. Kafka: add an internal listener advertised as kafka:9092, keep a separate one for the
     Windows host, and add the Spark-Kafka connector (Scala 2.12, version 3.5.4) to the image.
     Test with a few synthetic messages read by Spark.
- Tests on synthetic rows show that the code runs. They are not results.

## Open with faculty (owner to confirm)
- Must all six of the paper's models be reproduced?
- Required report format and presentation length?
