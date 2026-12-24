from spark_session import get_spark
from rules import add_features, keep_condition

OUTPUT = "output/clean_trips"

spark = get_spark("nyc-taxi-clean")

trips = spark.read.parquet("data/yellow_tripdata_2025-*.parquet")

# 1. Features, 2. cleaning rules (both defined in rules.py)
clean = add_features(trips).filter(keep_condition())

# 3. Save, then count from the saved files so the cleaning only runs once
clean.write.mode("overwrite").partitionBy("pickup_month").parquet(OUTPUT)

raw_n = trips.count()
clean_n = spark.read.parquet(OUTPUT).count()
print(f"Raw rows:   {raw_n:,}")
print(f"Clean rows: {clean_n:,}")
print(f"Removed:    {raw_n - clean_n:,} ({(raw_n - clean_n) / raw_n:.1%})")

spark.stop()
