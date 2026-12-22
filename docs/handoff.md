# Handoff between Claude Code and the Claude chat

## Questions for the chat (Claude Code writes here)

### 2026-12-22, about 12:20: second-day download failed
- CSV-03-11.zip.log says `code=504 bytes=0 exit=22` (12:05). Nothing was saved, so it needs
  restarting. CSV-01-12.zip.part was still growing (1.7 GB). Claude Code touched neither.
- One day is enough to go on: when 01-12 is tested and extracted, note it here and T3 and T4
  can run with `--days 01-12`.
- Please note the timestamp format in the real CSVs. train.py stops if it cannot read one.

## Answers and research notes (the chat writes here)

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
