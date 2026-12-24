from datetime import datetime

import pytest

from rules import add_features, keep_condition

COLUMNS = ["tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count", "trip_distance",
           "PULocationID", "DOLocationID", "payment_type", "fare_amount", "tip_amount", "total_amount"]

# A trip that passes every rule: 15 minutes, 3 miles, card, $15 fare, $3 tip.
GOOD = dict(
    tpep_pickup_datetime=datetime(2025, 3, 10, 18, 0),
    tpep_dropoff_datetime=datetime(2025, 3, 10, 18, 15),
    passenger_count=1, trip_distance=3.0, PULocationID=161, DOLocationID=236,
    payment_type=1, fare_amount=15.0, tip_amount=3.0, total_amount=22.0,
)
SCHEMA = ("tpep_pickup_datetime timestamp_ntz, tpep_dropoff_datetime timestamp_ntz, passenger_count long, "
          "trip_distance double, PULocationID int, DOLocationID int, payment_type long, "
          "fare_amount double, tip_amount double, total_amount double")


def kept(spark, **changes):
    row = {**GOOD, **changes}
    df = spark.createDataFrame([tuple(row[c] for c in COLUMNS)], SCHEMA)
    return add_features(df).filter(keep_condition()).count() == 1


def test_good_trip_is_kept(spark):
    assert kept(spark)


def test_features(spark):
    df = spark.createDataFrame([tuple(GOOD[c] for c in COLUMNS)], SCHEMA)
    row = add_features(df).first()
    assert row.duration_min == 15
    assert row.speed_mph == pytest.approx(12.0)
    assert row.pickup_hour == 18
    assert row.pickup_month == 3
    assert row.tip_pct == pytest.approx(20.0)


def test_tip_pct_only_for_card(spark):
    df = spark.createDataFrame([tuple({**GOOD, "payment_type": 2}[c] for c in COLUMNS)], SCHEMA)
    assert add_features(df).first().tip_pct is None


@pytest.mark.parametrize("changes", [
    dict(tpep_pickup_datetime=datetime(2024, 12, 31, 23, 50),
         tpep_dropoff_datetime=datetime(2025, 1, 1, 0, 5)),           # starts before 2025
    dict(tpep_dropoff_datetime=datetime(2025, 3, 10, 18, 0, 30)),      # under 1 minute
    dict(tpep_dropoff_datetime=datetime(2025, 3, 10, 22, 0)),          # over 180 minutes
    dict(tpep_dropoff_datetime=None),                                  # missing dropoff
    dict(trip_distance=0.0),
    dict(fare_amount=0.5),
    dict(total_amount=0.0),
    dict(passenger_count=7),
    dict(PULocationID=300),
    dict(DOLocationID=0),
    dict(trip_distance=30.0),                                          # 120 mph in 15 minutes
])
def test_bad_trips_are_removed(spark, changes):
    assert not kept(spark, **changes)


def test_empty_passenger_count_is_kept(spark):
    assert kept(spark, passenger_count=None)
