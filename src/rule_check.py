# Counts how many rows fail each cleaning rule on its own.
from pyspark.sql import functions as F

from spark_session import get_spark
from rules import add_features, rules, passes, original_passenger_rule

spark = get_spark("rule-check")

df = add_features(spark.read.parquet("data/yellow_tripdata_2025-*.parquet"))

checks = {"passenger_count 1-6 (original rule)": original_passenger_rule(), **rules()}

# One pass over the data: the total and every rule's fail count in the same aggregation
aggs = [F.count("*").alias("total")] + [
    F.sum((~passes(cond)).cast("int")).alias(name) for name, cond in checks.items()
]
row = df.agg(*aggs).collect()[0]
total = row["total"]

print(f"\nTotal rows: {total:,}\n")
for name in checks:
    n = row[name]
    print(f"{name:36s} fails: {n:>12,}  ({n / total:.1%})")

spark.stop()
