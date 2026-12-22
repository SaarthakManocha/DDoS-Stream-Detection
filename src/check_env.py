"""T2 check: does Spark, including MLlib, work inside the container?

Run: docker compose run --rm spark python src/check_env.py
Uses made-up rows. It tests the environment only and says nothing about detection quality.
"""
import os
import shutil

import numpy
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession

TMP = "data/_env_check"


def check(ok, name):
    if not ok:
        raise SystemExit(f"FAIL {name}")
    print(f"ok   {name}")


def main():
    spark = SparkSession.builder.appName("check_env").master("local[*]").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    java = spark.sparkContext._jvm.System.getProperty("java.version")
    print(f"spark {spark.version} | java {java} | numpy {numpy.__version__} "
          f"| cores {spark.sparkContext.defaultParallelism}")

    total = spark.sparkContext.parallelize(range(100)).map(lambda x: x * 2).sum()
    check(total == 9900, "Python worker processes")

    rows = [(float(i), int(i >= 50)) for i in range(100)]
    df = spark.createDataFrame(rows, ["x", "label"])
    try:
        df.write.mode("overwrite").parquet(TMP)
        check(spark.read.parquet(TMP).count() == 100, "Parquet write and read on the mounted folder")
    finally:
        shutil.rmtree(TMP, ignore_errors=True)
    check(not os.path.exists(TMP), "temporary files removed")

    data = VectorAssembler(inputCols=["x"], outputCol="features").transform(df)
    model = LogisticRegression(maxIter=10).fit(data)
    check(model.transform(data).count() == 100, "MLlib model fits and predicts")

    spark.stop()
    print("PASS")


if __name__ == "__main__":
    main()
