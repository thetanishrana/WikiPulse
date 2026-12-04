"""SparkSession setup shared by the streaming and batch jobs. Spark 4 needs JDK 17 or 21."""
from __future__ import annotations

import os
import sys
from typing import Any

from pyspark.sql import SparkSession

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"


def build_spark(cfg: dict[str, Any], app_name: str, *, with_kafka: bool = False) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # workers = driver's interpreter
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", cfg["detection"]["shuffle_partitions"])
    )
    if master := os.environ.get("SPARK_MASTER"):  # default: local[*] when run with python
        builder = builder.master(master)
    if with_kafka:
        builder = builder.config("spark.jars.packages", KAFKA_PACKAGE)
    return builder.getOrCreate()
