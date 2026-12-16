import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder
    .appName("rule-check")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "16")
    .getOrCreate()
)

trips = spark.read.parquet("data/yellow_tripdata_2025-*.parquet")

df = (
    trips
    .withColumn("duration_min",
        (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60)
    .withColumn("speed_mph",
        F.try_divide(F.col("trip_distance"), F.col("duration_min") / 60))
)

rules = {
    "pickup in Jan-Jun":      (F.col("tpep_pickup_datetime") >= "2025-01-01") & (F.col("tpep_pickup_datetime") < "2025-07-01"),
    "duration 1-180 min":     F.col("duration_min").between(1, 180),
    "distance 0.1-100":       F.col("trip_distance").between(0.1, 100),
    "fare 1-500":             F.col("fare_amount").between(1, 500),
    "total_amount > 0":       F.col("total_amount") > 0,
    "passenger_count 1-6":    F.col("passenger_count").between(1, 6),
    "pickup zone 1-265":      F.col("PULocationID").between(1, 265),
    "dropoff zone 1-265":     F.col("DOLocationID").between(1, 265),
    "speed < 80 mph":         F.col("speed_mph") < 80,
}

# a row "fails" a rule if the rule is false or the value is null
aggs = [
    F.sum((~F.coalesce(cond, F.lit(False))).cast("int")).alias(name)
    for name, cond in rules.items()
]

total = df.count()
row = df.agg(*aggs).collect()[0]

print(f"\nTotal rows: {total:,}\n")
for name in rules:
    n = row[name]
    print(f"{name:25s} fails: {n:>12,}  ({n / total:.1%})")

spark.stop()