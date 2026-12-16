# setuping environment variables for Hadoop and Spark
import os
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\hadoop\bin"
os.environ["SPARK_LOCAL_HOSTNAME"] = "localhost"

from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder
    .appName("nyc-taxi")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .getOrCreate()
)


# Setting up Spark session and reading data from parquet and csv files
trips = spark.read.parquet("data/yellow_tripdata_2025-*.parquet")
zones = spark.read.csv("data/taxi_zone_lookup.csv", header=True, inferSchema=True)

trips.printSchema()
print("Rows:", trips.count())
trips.show(5)
zones.show(5)

spark.stop()

spark.stop()


