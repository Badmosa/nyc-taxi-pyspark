"""Feature columns and cleaning rules, shared by clean.py, rule_check.py and the tests."""
from functools import reduce

from pyspark.sql import functions as F


def add_features(trips):
    return (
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


def rules():
    """Name -> condition. A row is kept only if every condition is true (null counts as a fail)."""
    return {
        "pickup in Jan-Jun":   (F.col("tpep_pickup_datetime") >= "2025-01-01")
                               & (F.col("tpep_pickup_datetime") < "2025-07-01"),
        "duration 1-180 min":  F.col("duration_min").between(1, 180),
        "distance 0.1-100":    F.col("trip_distance").between(0.1, 100),
        "fare 1-500":          F.col("fare_amount").between(1, 500),
        "total_amount > 0":    F.col("total_amount") > 0,
        # Relaxed rule: many 2025 trips have no passenger count, and the column isn't used.
        "passenger_count empty or <= 6":
                               F.col("passenger_count").isNull() | (F.col("passenger_count") <= 6),
        "pickup zone 1-265":   F.col("PULocationID").between(1, 265),
        "dropoff zone 1-265":  F.col("DOLocationID").between(1, 265),
        "speed < 80 mph":      F.col("speed_mph") < 80,
    }


def original_passenger_rule():
    """The first version of the passenger rule, kept so rule_check.py can show why it was relaxed."""
    return F.col("passenger_count").between(1, 6)


def passes(cond):
    """True only when the condition is true; null becomes False."""
    return F.coalesce(cond, F.lit(False))


def keep_condition(rule_map=None):
    rule_map = rule_map or rules()
    return reduce(lambda a, b: a & b, (passes(c) for c in rule_map.values()))
