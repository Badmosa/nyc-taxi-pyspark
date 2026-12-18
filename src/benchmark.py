import os
import time
import statistics
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

RUNS = 3

spark = (
    SparkSession.builder
    .appName("nyc-taxi-benchmark")
    .master("local[4]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "16")
    .config("spark.sql.adaptive.enabled", "false")   # so Spark doesn't swap join types
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .getOrCreate()
)

full = spark.read.parquet("output/clean_trips")
clean = full.select("PULocationID", "pickup_hour", "pickup_month", "fare_amount", "trip_distance")
zones = spark.read.csv("data/taxi_zone_lookup.csv", header=True, inferSchema=True)
pu = zones.select(F.col("LocationID").alias("PULocationID"), F.col("Borough").alias("pu_borough"))


def by_borough(d): return d.groupBy("pu_borough").agg(F.count("*"), F.avg("fare_amount"))
def by_hour(d):    return d.groupBy("pickup_hour").agg(F.count("*"), F.avg("trip_distance"))
def by_month(d):   return d.groupBy("pickup_month").agg(F.count("*"), F.avg("fare_amount"))


def execute(frame):
    frame.write.format("noop").mode("overwrite").save()


def timed(fn):
    t = time.perf_counter()
    fn()
    return time.perf_counter() - t


def sort_merge():
    execute(by_borough(clean.join(pu.hint("merge"), "PULocationID")))


def broadcast():
    execute(by_borough(clean.join(F.broadcast(pu), "PULocationID")))


def no_cache():
    j = clean.join(F.broadcast(pu), "PULocationID")
    for q in (by_borough, by_hour, by_month):
        execute(q(j))


def with_cache():
    j = clean.join(F.broadcast(pu), "PULocationID").persist(StorageLevel.MEMORY_AND_DISK)
    try:
        j.count()  # fills the cache (included in the timing)
        for q in (by_borough, by_hour, by_month):
            execute(q(j))
    finally:
        j.unpersist(blocking=True)


def scan_all():
    execute(full.groupBy("pickup_hour").count())


def scan_june():
    execute(full.filter(F.col("pickup_month") == 6).groupBy("pickup_hour").count())


def compare(name, label_a, fn_a, label_b, fn_b):
    """Run A and B alternately RUNS times and print the median of each."""
    a, b = [], []
    for i in range(RUNS):
        a.append(timed(fn_a))
        b.append(timed(fn_b))
        print(f"  run {i + 1}: {label_a} {a[-1]:5.1f}s | {label_b} {b[-1]:5.1f}s")
    ma, mb = statistics.median(a), statistics.median(b)
    print(f"{name}: {label_a} median {ma:.1f}s | {label_b} median {mb:.1f}s | difference {(ma - mb) / ma:+.0%}\n")
    return label_a, ma, label_b, mb


print("Warming up (not timed)...")
no_cache()
print()

results = [
    compare("TEST 1", "1a sort-merge join", sort_merge, "1b broadcast join", broadcast),
    compare("TEST 2", "2a no cache", no_cache, "2b cached (incl. fill)", with_cache),
    compare("TEST 3", "3a scan all months", scan_all, "3b scan June only", scan_june),
]

print("SUMMARY (median seconds)")
for la, ma, lb, mb in results:
    print(f"  {la:28s} {ma:6.1f}s")
    print(f"  {lb:28s} {mb:6.1f}s")

spark.stop()