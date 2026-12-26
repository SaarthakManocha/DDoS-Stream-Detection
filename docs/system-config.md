# System configuration

Written by `python src/system_config.py` on 2026-12-26. Do not edit by hand.
One laptop, one Kafka broker, Spark in local mode: a single-node setup, not a cluster.

## Laptop

| Item | Value |
|---|---|
| Processor | Intel(R) Core(TM) i7-1065G7 CPU @ 1.30GHz |
| Cores / threads | 4 / 8 |
| RAM | 15.6 GiB |
| Operating system | Microsoft Windows 11 Pro, version 10.0.26300 |

## Docker

| Item | Value |
|---|---|
| Docker Engine | 29.10.2 |
| Kernel | 6.18.58.1-microsoft-standard-WSL2 |
| Memory limit for all containers | 7.6 GiB |
| CPU threads available | 8 |

## Software in the containers

| Item | Value |
|---|---|
| Spark (PySpark) | 3.5.4 |
| Kafka | 3.9.0 |
| Java | 17.0.21.1 |
| Python | 3.11.18 |
| XGBoost (CPU build) | 3.0.5 |
| scikit-learn | 1.5.2 |
| numpy | 1.26.4 |
| pandas | 2.2.3 |
| pyarrow | 17.0.0 |
| confluent-kafka | 2.6.1 |
| matplotlib | 3.9.4 |
| System of the Spark image | Debian GNU/Linux 12 (bookworm) |

## Hadoop storage (T22)

Read from docs/results/hdfs_storage.json. Runs only when started by name; see docker-compose.yml.

| Item | Value |
|---|---|
| Hadoop (HDFS) | 3.3.6 |
| Name nodes / data nodes | 1 / 1 |
| Heap limit, name node / data node | 256m / 256m |
| Copies of each block | 1 |
| Block size | 128 MiB |

## Spark settings of the six-model experiment (T17)

Read from docs/results/paper_models.json. Everything not listed is Spark's default.

| Item | Value |
|---|---|
| `spark.master` | local[*] |
| `spark.driver.memory` | 4g |
| `spark.sql.shuffle.partitions` | 16 |
| `default parallelism` | 8 |

The settings of each model are in the same file, under `model_settings`.
