# Checks whether tip data can be trusted in each borough.
# Only card tips are recorded, so we look at how trips were paid and how many card trips show a $0 tip.
from pyspark.sql import functions as F

from spark_session import get_spark

spark = get_spark("tip-check", master="local[4]")

clean = spark.read.parquet("output/clean_trips").select("PULocationID", "payment_type", "tip_amount")
zones = spark.read.csv("data/taxi_zone_lookup.csv", header=True, inferSchema=True)
pu = zones.select(F.col("LocationID").alias("PULocationID"), F.col("Borough").alias("pu_borough"))
df = clean.join(F.broadcast(pu), "PULocationID", "left")


def share(cond):
    return F.round(F.avg(cond.cast("int")) * 100, 1)


(
    df.groupBy("pu_borough")
    .agg(
        F.count("*").alias("trips"),
        share(F.col("payment_type") == 1).alias("card_pct"),
        share(F.col("payment_type") == 2).alias("cash_pct"),
        # payment_type 0: neither card nor cash (these rows also have no passenger count)
        share(F.col("payment_type") == 0).alias("type_0_pct"),
        F.round(F.avg(F.when(F.col("payment_type") == 1, (F.col("tip_amount") == 0).cast("int"))) * 100, 1)
         .alias("zero_tip_pct_of_card"),
    )
    .orderBy(F.desc("trips"))
    .show()
)

spark.stop()
