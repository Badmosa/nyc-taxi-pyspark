# First look at the data: schema, row count and sample rows.
from src.spark_session import get_spark

spark = get_spark("nyc-taxi")

trips = spark.read.parquet("data/yellow_tripdata_2025-*.parquet")
zones = spark.read.csv("data/taxi_zone_lookup.csv", header=True, inferSchema=True)

trips.printSchema()
print("Rows:", trips.count())
trips.show(5)
zones.show(5)

spark.stop()
