# check how many card trips there have zero recorded tip.

import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder
    .appName("tip-check")
    .master("local[4]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "16")
    .getOrCreate()
)

clean = spark.read.parquet("output/clean_trips").select("PULocationID", "payment_type", "tip_amount")
zones = spark.read.csv("data/taxi_zone_lookup.csv", header=True, inferSchema=True)
pu = zones.select(F.col("LocationID").alias("PULocationID"), F.col("Borough").alias("pu_borough"))
df = clean.join(F.broadcast(pu), "PULocationID", "left")

(
    df.groupBy("pu_borough")
    .agg(
        F.count("*").alias("trips"),
        F.round(F.avg((F.col("payment_type") == 1).cast("int")) * 100, 1).alias("card_share_pct"),
        F.round(F.avg(F.when(F.col("payment_type") == 1, (F.col("tip_amount") == 0).cast("int"))) * 100, 1)
         .alias("zero_tip_pct_of_card"),
    )
    .orderBy(F.desc("trips"))
    .show()
)

spark.stop()


