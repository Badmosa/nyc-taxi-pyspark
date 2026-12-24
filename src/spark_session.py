"""One place to build the Spark session used by every script."""
import os

from pyspark.sql import SparkSession

# Windows-only setup: Spark needs winutils.exe and hadoop.dll (see README).
if os.name == "nt":
    os.environ.setdefault("HADOOP_HOME", r"C:\hadoop")
    os.environ["PATH"] += os.pathsep + os.path.join(os.environ["HADOOP_HOME"], "bin")

# Spark rejects hostnames with underscores (e.g. Dell_Vostro), so pin it to localhost.
os.environ.setdefault("SPARK_LOCAL_HOSTNAME", "localhost")


def get_spark(app_name, master="local[*]", extra_conf=None):
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "16")
    )
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
