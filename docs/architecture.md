# Architecture

    Parquet sample -> replay producer -> Kafka topic "flows"
                   -> Spark Structured Streaming + saved MLlib pipeline
                   -> predictions -> dashboard and simulated block list

Offline: CSV -> src/prepare_data.py -> Parquet -> training -> saved PipelineModel.
No Hadoop/HDFS: local disk is enough on one machine.
Streaming uses the Spark-Kafka connector (spark-sql-kafka, matching Spark 3.5.4), built into the image.
Demo model: Logistic Regression trained on 01-12. On 03-11 it beat Random Forest on false alarms and
recall. That choice used 03-11, so 03-11 is no longer a clean test of it.

## Evaluation decisions
- Drop identifiers from features: flow ID, IPs, timestamp, SimillarHTTP, Inbound.
  Inbound may track the label closely; check before any use.
- Train with and without destination and source ports; a large gap suggests leakage.
- Prefer a time-ordered split within a day. A random split puts near-identical
  flows on both sides.
- Benign is a tiny class: use class weights or downsampled attacks for training, and
  say which. Sampling changes the class ratio, so precision depends on the sample.
- Do not use accuracy as the headline metric.
- Same preprocessing for training and streaming (one saved pipeline).

## Models
Core: Logistic Regression, Random Forest, then XGBoost.
Naive Bayes, SVM, K-Means only if faculty asks for all six from the paper.
