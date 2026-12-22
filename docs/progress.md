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

Found, not fixed:
- Kafka is reachable only from inside its own container. From another container,
  `kafka:9092` redirects to `localhost:9092` and fails. T5 needs an internal listener
  advertised as `kafka:9092`.
- The Spark-Kafka connector is not in the image.
- Docker has about 7.6 GiB of memory, not 16; prepare_data.py gives Spark 5 GB of it.
- prepare_data.py writes no counts file unless both days are present.
- data/processed_counts.csv is git-ignored, so the counts must be copied into docs/.
- The numbers in paper-notes.md taken from the paper's Table 4 were not rechecked here
  (the table is an image).
