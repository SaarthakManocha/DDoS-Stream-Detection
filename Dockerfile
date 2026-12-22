FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Spark-Kafka connector for Spark 3.5.4 (Scala 2.12). Baked in so the demo needs no internet.
ARG MAVEN=https://repo1.maven.org/maven2
ARG JARS=/usr/local/lib/python3.11/site-packages/pyspark/jars/
ADD --chmod=644 --checksum=sha256:9c287d824ea2549bbd722a433336c3d4bc1bfc09feb421ed533dae46b08ebf66 \
    ${MAVEN}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.4/spark-sql-kafka-0-10_2.12-3.5.4.jar ${JARS}
ADD --chmod=644 --checksum=sha256:18043c25b7a52b533b9760059beba47825f607aa5ee0e10d43ce007119813b66 \
    ${MAVEN}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.4/spark-token-provider-kafka-0-10_2.12-3.5.4.jar ${JARS}
ADD --chmod=644 --checksum=sha256:9d0a9058c8ede79db6e54ae378ed16fe8d1bead2894635a4aa6aa0b7981668c6 \
    ${MAVEN}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar ${JARS}
ADD --chmod=644 --checksum=sha256:ea0505ee7515e58b1ac0e686e4d1a5d9f7d808e251a61bc371aa0595b9963f83 \
    ${MAVEN}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar ${JARS}
WORKDIR /app
