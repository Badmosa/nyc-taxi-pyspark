import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder
    .appName("nyc-taxi-clean")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "16")
    .getOrCreate()
)

trips = spark.read.parquet("data/yellow_tripdata_2025-*.parquet")

# 1. Features
df = (
    trips
    .withColumn("duration_min",
        (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60)
    .withColumn("speed_mph", F.try_divide(F.col("trip_distance"), F.col("duration_min") / 60))
    .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
    .withColumn("pickup_dow", F.dayofweek("tpep_pickup_datetime"))
    .withColumn("pickup_month", F.month("tpep_pickup_datetime"))
    .withColumn("tip_pct",
        F.when(F.col("payment_type") == 1,
               F.try_divide(F.col("tip_amount"), F.col("fare_amount")) * 100))
)

# 2. Cleaning rules
clean = df.filter(
    F.col("tpep_pickup_datetime").isNotNull()
    & F.col("tpep_dropoff_datetime").isNotNull()
    & (F.col("tpep_pickup_datetime") >= "2025-01-01")
    & (F.col("tpep_pickup_datetime") < "2025-07-01")
    & F.col("duration_min").between(1, 180)
    & F.col("trip_distance").between(0.1, 100)
    & F.col("fare_amount").between(1, 500)
    & (F.col("total_amount") > 0)
    & (F.col("passenger_count").isNull() | (F.col("passenger_count") <= 6))
    & F.col("PULocationID").between(1, 265)
    & F.col("DOLocationID").between(1, 265)
    & (F.col("speed_mph") < 80)
)

raw_n = trips.count()
clean_n = clean.count()
print(f"Raw rows:   {raw_n:,}")
print(f"Clean rows: {clean_n:,}")
print(f"Removed:    {raw_n - clean_n:,} ({(raw_n - clean_n) / raw_n:.1%})")

# 3. Save
clean.write.mode("overwrite").partitionBy("pickup_month").parquet("output/clean_trips")

spark.stop()