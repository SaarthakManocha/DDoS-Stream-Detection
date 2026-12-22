# DDoS-Stream-Detection

Sixth-semester BDA project. Kafka + Spark pipeline that classifies network flows
from CICDDoS2019 as benign or attack.

Base paper: Ahmad et al., "DDoS Attacks Detection and Prevention on Real-Time
Streaming Data Using Machine Learning Methods With Kafka and Apache Spark",
IEEE Access, vol. 14, 2026. See docs/paper-notes.md before quoting its numbers.

Status: docs/progress.md. Plan: docs/tasks.md. Claude Code instructions: CLAUDE.md.

## Setup
1. Install Docker Desktop (WSL2 backend).
2. Download the CSV archives from https://www.unb.ca/cic/datasets/ddos-2019.html
3. Extract the first day into data/raw/01-12 and the second into data/raw/03-11.
4. From this folder:

       docker compose build
       docker compose run --rm spark python src/prepare_data.py

Output: data/processed (Parquet) and docs/processed_counts.csv.
Add `--days 01-12` to run one day only.

## Train
    docker compose run --rm spark python src/train.py

## Live demo
    docker compose up -d --wait kafka
    docker compose run --rm spark python src/stream_score.py

When it prints READY, in a second terminal:

    docker compose run --rm spark python src/replay.py --rate 200 --rows 5000

Afterwards: `docker compose down`
