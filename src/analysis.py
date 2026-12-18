import os

import tip_check
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (
    SparkSession.builder
    .appName("nyc-taxi-analysis")
    .master("local[4]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "16")
    .getOrCreate()
)

# Load only the columns we need (Parquet skips the rest)
clean = spark.read.parquet("output/clean_trips").select(
    "PULocationID", "pickup_hour", "pickup_month",
    "fare_amount", "tip_pct", "trip_distance", "duration_min", "total_amount",
)
zones = spark.read.csv("data/taxi_zone_lookup.csv", header=True, inferSchema=True)

# Broadcast join: the zones table is tiny, so Spark copies it to every worker
# instead of shuffling 21M rows.
pu = zones.select(
    F.col("LocationID").alias("PULocationID"),
    F.col("Borough").alias("pu_borough"),
    F.col("Zone").alias("pu_zone"),
)
df = clean.join(F.broadcast(pu), "PULocationID", "left")

# Tip % only makes sense for card trips, and we cap extreme values
tip = F.when(F.col("tip_pct").between(0, 100), F.col("tip_pct"))

def save(frame, name):
    frame.write.mode("overwrite").parquet(f"output/results/{name}")

# 1. Trips and fares by hour of day
by_hour = (
    df.groupBy("pickup_hour")
    .agg(
        F.count("*").alias("trips"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.avg(tip), 2).alias("avg_tip_pct"),
    )
    .orderBy("pickup_hour")
)
by_hour.show(24)
save(by_hour, "by_hour")

# 2. Top 10 pickup zones
top_zones = (
    df.groupBy("pu_zone", "pu_borough")
    .agg(F.count("*").alias("trips"), F.round(F.avg("fare_amount"), 2).alias("avg_fare"))
    .orderBy(F.desc("trips"))
    .limit(10)
)
top_zones.show(truncate=False)
save(top_zones, "top_zones")

# 3. Borough summary
by_borough = (
    df.groupBy("pu_borough")
    .agg(
        F.count("*").alias("trips"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
        F.round(F.avg("trip_distance"), 2).alias("avg_distance_mi"),
        F.round(F.avg("duration_min"), 1).alias("avg_duration_min"),
        F.round(F.avg(tip), 2).alias("avg_tip_pct"),
    )
    .orderBy(F.desc("trips"))
)
by_borough.show()
save(by_borough, "by_borough")

# 4. Window function: top 3 pickup zones for every hour
zone_hour = df.groupBy("pickup_hour", "pu_zone").agg(F.count("*").alias("trips"))
w = Window.partitionBy("pickup_hour").orderBy(F.desc("trips"))
top3_per_hour = (
    zone_hour.withColumn("rank", F.row_number().over(w))
    .filter(F.col("rank") <= 3)
    .orderBy("pickup_hour", "rank")
)
top3_per_hour.show(72, truncate=False)
save(top3_per_hour, "top3_zones_per_hour")

# 5. Monthly trend
by_month = (
    df.groupBy("pickup_month")
    .agg(
        F.count("*").alias("trips"),
        F.round(F.sum("total_amount"), 0).alias("revenue"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
    )
    .orderBy("pickup_month")
)
by_month.show()
save(by_month, "by_month")

spark.stop()


